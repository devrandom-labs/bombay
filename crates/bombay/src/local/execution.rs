use core::convert::Infallible;
use core::future::{Future, pending};
use core::num::NonZeroUsize;
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle, JoinSet};

use crate::local::ingress::{InFlightWorkGuard, ResidentActivity};
use crate::local::mailbox::MailboxCapacity;
use crate::observe::{self, Observation, Publisher};

/// Why an `Answer::pipe` or `ActorAnswer::pipe` request was refused
/// synchronously without starting its future.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PipeRefusal {
    /// The actor already has `limit` piped futures in flight or awaiting
    /// completion delivery.
    #[error("actor already has {limit} piped futures in flight")]
    LimitReached {
        /// Configured per-call in-flight ceiling passed to `Answer::pipe`.
        limit: NonZeroUsize,
    },
    /// The actor's activation task table reached its configured mailbox
    /// capacity across all active capabilities.
    #[error("actor activation task table reached mailbox capacity {capacity}")]
    ActorTasksFull {
        /// Configured mailbox capacity of the owning actor.
        capacity: usize,
    },
}

/// Run `retirement` on `runtime` for an owner that was dropped and cannot wait for it.
///
/// A runtime that stops first cancels it, unless whoever ends the runtime joins the task.
pub(crate) fn retire_detached(
    runtime: &Handle,
    retirement: impl Future<Output = ()> + Send + 'static,
) -> JoinHandle<()> {
    runtime.spawn(retirement)
}

struct PipedTasks {
    in_flight: usize,
    retire: Option<Publisher<()>>,
    retired: Observation<()>,
}

impl PipedTasks {
    fn new() -> Self {
        let (retire, retired) = observe::pair();
        Self {
            in_flight: 0,
            retire: Some(retire),
            retired,
        }
    }

    fn signal_retirement(&mut self) {
        if let Some(retire) = self.retire.take() {
            retire.complete(());
        }
    }
}

impl Drop for PipedTasks {
    fn drop(&mut self) {
        self.signal_retirement();
    }
}

impl<E> ActivationTasks<E> {
    pub(crate) fn new() -> Self {
        Self {
            tasks: JoinSet::new(),
            unsettled: Vec::new(),
            pipes: None,
            resident: None,
            continuing: None,
        }
    }

    pub(crate) fn with_resident(mut self, activity: Arc<ResidentActivity>) -> Self {
        self.resident = Some(activity);
        self
    }

    pub(crate) fn mark_turn_epilogue(&self) {
        if let Some(resident) = &self.resident {
            resident.mark_turn_epilogue();
        }
    }

    pub(crate) fn signal_retirement(&mut self) {
        if let Some(pipes) = self.pipes.as_mut() {
            pipes.signal_retirement();
        }
    }

    /// Refuse a task beyond as many as the actor's mailbox has slots.
    pub(crate) fn check_task_capacity(
        &self,
        mailbox_capacity: MailboxCapacity,
    ) -> Result<(), PipeRefusal> {
        let capacity = mailbox_capacity.get();
        if self.tasks.len() < capacity {
            Ok(())
        } else {
            Err(PipeRefusal::ActorTasksFull { capacity })
        }
    }

    pub(crate) fn check_pipe_capacity(
        &mut self,
        limit: NonZeroUsize,
        mailbox_capacity: MailboxCapacity,
    ) -> Result<Observation<()>, PipeRefusal> {
        let in_flight = self.pipes.as_ref().map_or(0, |pipes| pipes.in_flight);
        if in_flight >= limit.get() {
            return Err(PipeRefusal::LimitReached { limit });
        }
        self.check_task_capacity(mailbox_capacity)?;
        let pipes = self
            .pipes
            .get_or_insert_with(|| Box::new(PipedTasks::new()));
        Ok(pipes.retired.clone())
    }

    /// A future that ends once the actor offered the settlement of the
    /// interpretation asking for it, or retires.
    ///
    /// A task that awaits it before sending its control event sends that
    /// event after every source input the interpretation settled.
    pub(crate) fn settlement_offered(&mut self) -> impl Future<Output = ()> + Send + use<E> {
        let (held, released) = oneshot::channel::<Infallible>();
        self.unsettled.push(held);
        async move {
            // Nothing is ever sent: the dropped sender is the release.
            let _released: Result<Infallible, oneshot::error::RecvError> = released.await;
        }
    }

    /// The actor offered every settlement it held.
    pub(crate) fn release_settled(&mut self) {
        self.unsettled.clear();
        self.continuing = None;
    }

    pub(crate) fn spawn(&mut self, task: impl Future<Output = Result<(), E>> + Send + 'static)
    where
        E: Send + 'static,
    {
        self.tasks.spawn(async move {
            match task.await {
                Ok(()) => TaskCompletion::Settled,
                Err(event) => TaskCompletion::Control(event),
            }
        });
    }

    pub(crate) fn spawn_event(&mut self, task: impl Future<Output = E> + Send + 'static)
    where
        E: Send + 'static,
    {
        // Keep the event here until the original actor or its retirement joins it.
        self.tasks
            .spawn(async move { TaskCompletion::Control(task.await) });
    }

    pub(crate) fn spawn_piped(&mut self, task: impl Future<Output = Result<(), E>> + Send + 'static)
    where
        E: Send + 'static,
    {
        let pipes = self
            .pipes
            .get_or_insert_with(|| Box::new(PipedTasks::new()));
        pipes.in_flight += 1;
        let work = ResidentActivity::begin_work(self.resident.as_ref());
        self.tasks.spawn(async move {
            match task.await {
                Ok(()) => TaskCompletion::Settled,
                Err(event) => TaskCompletion::Piped { event, work },
            }
        });
    }

    pub(crate) fn len(&self) -> usize {
        self.tasks.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    pub(crate) async fn next_event(&mut self) -> Result<E, JoinError>
    where
        E: 'static,
    {
        loop {
            match self.tasks.join_next().await {
                Some(Ok(TaskCompletion::Settled)) => {}
                Some(Ok(TaskCompletion::Control(event))) => return Ok(event),
                Some(Ok(TaskCompletion::Piped { event, work })) => {
                    if let Some(pipes) = self.pipes.as_mut() {
                        debug_assert!(
                            pipes.in_flight > 0,
                            "piped task completed with zero in-flight count"
                        );
                        pipes.in_flight = pipes.in_flight.saturating_sub(1);
                    }
                    self.continuing = Some(work);
                    return Ok(event);
                }
                Some(Err(failure)) => return Err(failure),
                None => pending().await,
            }
        }
    }

    /// Receive every original joined capability result into its surviving local lanes.
    ///
    /// The original task set and both receiving lanes remain outside this future.
    pub(crate) async fn receive_settlement(
        &mut self,
        control: &mut Vec<E>,
        failures: &mut Vec<JoinError>,
    ) where
        E: 'static,
    {
        self.signal_retirement();
        self.release_settled();
        while let Some(completed) = self.tasks.join_next().await {
            match completed {
                Ok(TaskCompletion::Settled) => {}
                Ok(TaskCompletion::Control(event) | TaskCompletion::Piped { event, .. }) => {
                    control.push(event);
                }
                Err(failure) => failures.push(failure),
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn settle(mut self) -> (Vec<E>, Vec<JoinError>)
    where
        E: 'static,
    {
        let mut control = Vec::new();
        let mut failures = Vec::new();
        self.receive_settlement(&mut control, &mut failures).await;
        (control, failures)
    }
}

enum TaskCompletion<Event> {
    Settled,
    Control(Event),
    Piped {
        event: Event,
        work: InFlightWorkGuard,
    },
}

/// Actor-owned startup and external work with exact control-event custody.
pub(crate) struct ActivationTasks<E> {
    tasks: JoinSet<TaskCompletion<E>>,
    /// Held for each task that waits for its interpretation's settlement.
    unsettled: Vec<oneshot::Sender<Infallible>>,
    pipes: Option<Box<PipedTasks>>,
    /// The entity resident whose work the piped tasks are.
    resident: Option<Arc<ResidentActivity>>,
    /// The piped step whose outcome the actor is folding now.
    continuing: Option<InFlightWorkGuard>,
}

/// Affine fact that the actor's task owner requested forced retirement.
pub(crate) struct OwnerCancellation;

/// One acquired primary retirement cause, owned exactly once by Driver completion.
#[allow(
    dead_code,
    reason = "the task owner destroys the retained cause after assessing it; in-crate kernel tests inspect it"
)]
pub(crate) enum LocalRetirementRequest {
    OwnerCancellation(OwnerCancellation),
    CapabilityFailed(JoinError),
}

pub(in crate::local) fn close_owner_cancellation(
    mut receiver: oneshot::Receiver<OwnerCancellation>,
) -> Option<()> {
    receiver.close();
    match receiver.try_recv() {
        Ok(OwnerCancellation) => Some(()),
        Err(oneshot::error::TryRecvError::Empty | oneshot::error::TryRecvError::Closed) => None,
    }
}

#[cfg(test)]
mod capability_failure_custody {
    use std::any::Any;
    use std::future::{Future, pending};
    use std::panic::{panic_any, resume_unwind};
    use std::ptr;
    use std::task::{Context, Poll, Waker};

    use std::time::Duration;

    use tokio::sync::oneshot;
    use tokio::{task, time};

    use crate::local::execution::{ActivationTasks, OwnerCancellation, close_owner_cancellation};

    const LIMIT: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn settlement_joins_every_task_after_failure_and_retains_events_and_errors() {
        let first_payload = Box::new(vec![11_u64, 111]);
        let later_payload = Box::new(vec![22_u64, 122]);
        let event = vec![33_u64, 133];
        let event_allocation = event.as_ptr() as usize;
        let (ready, reached) = oneshot::channel();
        let (later_ready, later_reached) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let mut tasks = ActivationTasks::<Vec<u64>>::new();
        tasks.spawn(async move {
            ready
                .send(task::id())
                .expect("the caller observes the first task starting");
            panic_any(first_payload);
        });
        tasks.spawn(async move {
            later_ready
                .send(task::id())
                .expect("the caller observes the later task starting");
            panic_any(later_payload);
        });
        tasks.spawn(async move {
            released
                .await
                .expect("the owner explicitly releases the final task");
            Err(event)
        });
        let first_task_id = reached.await.expect("the first actual task started");
        let later_task_id = later_reached.await.expect("the later actual task started");
        let mut settlement = Box::pin(tasks.settle());
        let mut context = Context::from_waker(Waker::noop());
        let waiting = settlement.as_mut().poll(&mut context);
        assert!(matches!(waiting, Poll::Pending));
        release
            .send(())
            .expect("the blocked actual task receives its release");
        let (events, failures) = settlement.await;
        assert_eq!(events, [vec![33, 133]]);
        assert_eq!(events[0].as_ptr() as usize, event_allocation);
        assert_eq!(failures.len(), 2);
        let mut failed_task_ids = failures
            .iter()
            .map(|failure| {
                assert!(failure.is_panic());
                failure.id()
            })
            .collect::<Vec<_>>();
        failed_task_ids.sort();
        let mut original_task_ids = [first_task_id, later_task_id];
        original_task_ids.sort();
        assert_eq!(failed_task_ids, original_task_ids);
    }

    #[test]
    fn owner_receiver_close_retains_only_the_accepted_unread_occurrence() {
        let (sender, receiver) = oneshot::channel();
        let admitted = sender.send(OwnerCancellation);
        assert!(admitted.is_ok());
        let unread = close_owner_cancellation(receiver);
        assert_eq!(unread, Some(()));

        let (sender, receiver) = oneshot::channel();
        let unread = close_owner_cancellation(receiver);
        assert_eq!(unread, None);
        let refused = sender.send(OwnerCancellation);
        assert!(matches!(refused, Err(OwnerCancellation)));

        let (sender, mut receiver) = oneshot::channel();
        let admitted = sender.send(OwnerCancellation);
        assert!(admitted.is_ok());
        let acquired = receiver.try_recv();
        assert!(matches!(acquired, Ok(OwnerCancellation)));
        let unread = close_owner_cancellation(receiver);
        assert_eq!(unread, None);
    }

    #[tokio::test]
    async fn activation_task_custody_reports_pending_work_until_it_settles() {
        let mut tasks = ActivationTasks::<u64>::new();
        assert!(tasks.is_empty());
        tasks.spawn(async { Ok(()) });
        assert!(!tasks.is_empty());
        let (completed, failures) = tasks.settle().await;
        assert_eq!(failures.len(), 0);
        assert_eq!(completed.len(), 0);
    }

    #[tokio::test]
    async fn activation_task_event_returns_exact_panic_and_cancellation() {
        let panic_payload: Box<dyn Any + Send> = Box::new(vec![19_u64, 23]);
        let panic_payload_identity: *const (dyn Any + Send) = panic_payload.as_ref();
        let mut panicking = ActivationTasks::<u64>::new();
        panicking.spawn(async move { resume_unwind(panic_payload) });
        let failure = panicking
            .next_event()
            .await
            .expect_err("the exact task failure is returned");
        assert!(failure.is_panic());
        let payload = failure.into_panic();
        let received_payload_identity: *const (dyn Any + Send) = payload.as_ref();
        assert!(ptr::eq(received_payload_identity, panic_payload_identity));
        assert!(panicking.is_empty());

        let mut cancelled = ActivationTasks::<u64>::new();
        cancelled.spawn(async { pending::<Result<(), u64>>().await });
        cancelled.tasks.abort_all();
        let failure = cancelled
            .next_event()
            .await
            .expect_err("cancelled activation work is retained");
        assert!(failure.is_cancelled());
        assert!(cancelled.is_empty());
    }

    #[tokio::test]
    async fn a_task_waiting_for_its_settlement_sends_only_after_the_release() {
        let mut tasks = ActivationTasks::<u64>::new();
        let offered = tasks.settlement_offered();
        let (sent, mut received) = oneshot::channel();
        tasks.spawn(async move {
            offered.await;
            sent.send(7_u64)
                .expect("the test still reads the task's event");
            Ok(())
        });
        // This runtime has one thread: each yield runs the task as far as it goes.
        for _ in 0..8 {
            task::yield_now().await;
            assert!(matches!(
                received.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }

        tasks.release_settled();

        let sent = time::timeout(LIMIT, received)
            .await
            .expect("the released task sends its event");
        assert_eq!(sent.ok(), Some(7));
        let (events, failures) = tasks.settle().await;
        assert_eq!(events, Vec::<u64>::new());
        assert_eq!(failures.len(), 0);
    }

    #[tokio::test]
    async fn retirement_releases_a_task_still_waiting_for_its_settlement() {
        let mut tasks = ActivationTasks::<u64>::new();
        let offered = tasks.settlement_offered();
        tasks.spawn(async move {
            offered.await;
            Err(41_u64)
        });

        let (events, failures) = time::timeout(LIMIT, tasks.settle())
            .await
            .expect("retirement joins the waiting task");

        assert_eq!(events, [41]);
        assert_eq!(failures.len(), 0);
    }
}
