use crate::observe::Publisher;
use behavior::{Behavior, BehaviorAddr, BehaviorMessage, User, UserEvent};
use communication::{Consumer, Drained, MailboxOwner, MailboxRef, Received};
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::Notify;

const EPILOGUE_FLAG: usize = 1;
const WORK_UNIT: usize = 2;
const SINGLE_TURN_EPILOGUE: usize = WORK_UNIT | EPILOGUE_FLAG;

/// Shared wakeup channel between resident work trackers and capacity-queued activations.
///
/// Pairs `Ordering::SeqCst` operations on `waiting_activations` with `work_state`
/// transitions so uncontended entity turns pay zero `Notify` mutex overhead while
/// contended capacity waits never miss a wakeup.
pub(crate) struct IdleWakeup {
    waiting_activations: Arc<AtomicUsize>,
    became_idle: Arc<Notify>,
}

impl IdleWakeup {
    pub(crate) const fn new(
        waiting_activations: Arc<AtomicUsize>,
        became_idle: Arc<Notify>,
    ) -> Self {
        Self {
            waiting_activations,
            became_idle,
        }
    }

    fn notify_if_waiting(&self) {
        if self.waiting_activations.load(Ordering::SeqCst) > 0 {
            self.became_idle.notify_waiters();
        }
    }
}

/// Atomic residency activity and per-entity in-flight work tracker for entity
/// idle passivation and eviction wakeups (`B14`, `B15`, `H-1`).
///
/// Packs `(in_flight_count << 1) | epilogue_flag` into one atomic word so turn
/// epilogue marking, new message arrival, and turn completion never drift or wrap;
/// transitions notify `became_idle` only when `waiting_activations > 0`.
pub(crate) struct ResidentActivity {
    epoch: tokio::time::Instant,
    last_activity_nanos: AtomicU64,
    work_state: AtomicUsize,
    wakeup: Option<IdleWakeup>,
}

/// Counts one command as unfinished work of its resident until dropped.
pub(crate) struct InFlightWorkGuard(Option<Arc<ResidentActivity>>);

impl Drop for InFlightWorkGuard {
    fn drop(&mut self) {
        if let Some(activity) = &self.0 {
            activity.touch();
            let mut prev = activity.work_state.load(Ordering::Relaxed);
            loop {
                let next = (prev & !EPILOGUE_FLAG)
                    .checked_sub(WORK_UNIT)
                    .expect("resident in-flight work count underflow");
                match activity.work_state.compare_exchange_weak(
                    prev,
                    next,
                    Ordering::SeqCst,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        if (next == 0 || (prev & EPILOGUE_FLAG) != 0)
                            && let Some(wakeup) = &activity.wakeup
                        {
                            wakeup.notify_if_waiting();
                        }
                        break;
                    }
                    Err(actual) => prev = actual,
                }
            }
        }
    }
}

impl ResidentActivity {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
            last_activity_nanos: AtomicU64::new(0),
            work_state: AtomicUsize::new(0),
            wakeup: None,
        }
    }

    pub(crate) fn with_idle_wakeup(wakeup: IdleWakeup) -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
            last_activity_nanos: AtomicU64::new(0),
            work_state: AtomicUsize::new(0),
            wakeup: Some(wakeup),
        }
    }

    pub(crate) fn begin_work(activity: Option<&Arc<Self>>) -> InFlightWorkGuard {
        if let Some(tracker) = activity {
            let mut prev = tracker.work_state.load(Ordering::Relaxed);
            loop {
                let next = (prev & !EPILOGUE_FLAG)
                    .checked_add(WORK_UNIT)
                    .expect("resident in-flight work count overflow");
                match tracker.work_state.compare_exchange_weak(
                    prev,
                    next,
                    Ordering::SeqCst,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        tracker.touch();
                        if (prev & EPILOGUE_FLAG) != 0
                            && let Some(wakeup) = &tracker.wakeup
                        {
                            wakeup.notify_if_waiting();
                        }
                        break;
                    }
                    Err(actual) => prev = actual,
                }
            }
        }
        InFlightWorkGuard(activity.cloned())
    }

    pub(crate) fn mark_turn_epilogue(&self) {
        let _marked = self.work_state.compare_exchange(
            WORK_UNIT,
            SINGLE_TURN_EPILOGUE,
            Ordering::SeqCst,
            Ordering::Relaxed,
        );
    }

    pub(crate) fn is_completing_last_turn(&self) -> bool {
        self.work_state.load(Ordering::SeqCst) == SINGLE_TURN_EPILOGUE
    }

    pub(crate) fn has_in_flight_work(&self) -> bool {
        (self.work_state.load(Ordering::SeqCst) >> 1) > 0
    }

    pub(crate) fn touch(&self) {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.epoch);
        // An unrepresentable age leaves the latest representable stamp standing.
        if let Ok(nanos) = u64::try_from(elapsed.as_nanos()) {
            self.last_activity_nanos.fetch_max(nanos, Ordering::Release);
        }
    }

    /// When the resident will have been idle for `idle_after`, or `None` when that is past
    /// the clock's range, so never.
    pub(crate) fn deadline(&self, idle_after: Duration) -> Option<tokio::time::Instant> {
        let nanos = self.last_activity_nanos.load(Ordering::Acquire);
        self.epoch
            .checked_add(Duration::from_nanos(nanos))?
            .checked_add(idle_after)
    }
}

impl<A, M> Clone for EndpointMailbox<A, M> {
    fn clone(&self) -> Self {
        match self {
            Self::Standard { mailbox, admission } => Self::Standard {
                mailbox: mailbox.clone(),
                admission: admission.clone(),
            },
            Self::Entity {
                mailbox,
                admission,
                activity,
            } => Self::Entity {
                mailbox: mailbox.clone(),
                admission: admission.clone(),
                activity: activity.clone(),
            },
            Self::Owned { mailbox, admission } => Self::Owned {
                mailbox: mailbox.clone(),
                admission: Arc::clone(admission),
            },
        }
    }
}

impl<A, M> EndpointMailbox<A, M> {
    pub(in crate::local) fn close_admission(&self) -> AdmissionClosure {
        match self {
            Self::Standard { admission, .. } => Admission::close_from_endpoint(admission),
            Self::Entity { admission, .. } => Admission::close_from_endpoint(admission),
            Self::Owned { admission, .. } => admission.close(),
        }
    }
}

/// Stage at which an ordered fence operation failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FenceFailure {
    /// The fence was not enqueued.
    #[error("fence was not enqueued")]
    Enqueue,
    /// The fence was enqueued but not acknowledged.
    #[error("fence was enqueued but not acknowledged")]
    Acknowledgement,
}

pub(crate) trait IngressMode<B: Behavior> {
    type Item: Send;
    type Retired;

    fn endpoint(
        mailbox: MailboxRef<Self::Item>,
        admission: Weak<Admission<Self::Item>>,
    ) -> EndpointMailbox<BehaviorAddr<B>, BehaviorMessage<B>>;

    /// The event `item` carries. `serving` takes over the item's claim on its
    /// resident, which outlives the item while the event is processed.
    fn into_event(item: Self::Item, serving: &mut InFlightWorkGuard) -> Option<B::Event>;

    fn retain_at_retirement(item: Self::Item) -> Option<Self::Retired>;
}

impl<B> IngressMode<B> for StandardIngress
where
    B: Behavior,
    B::Event: UserEvent<Addr = BehaviorAddr<B>, Message = BehaviorMessage<B>>,
    User<BehaviorAddr<B>, BehaviorMessage<B>>: Send,
{
    type Item = User<BehaviorAddr<B>, BehaviorMessage<B>>;
    type Retired = Self::Item;

    fn endpoint(
        mailbox: MailboxRef<Self::Item>,
        admission: Weak<Admission<Self::Item>>,
    ) -> EndpointMailbox<BehaviorAddr<B>, BehaviorMessage<B>> {
        EndpointMailbox::Standard { mailbox, admission }
    }

    fn into_event(user: Self::Item, _: &mut InFlightWorkGuard) -> Option<B::Event> {
        Some(B::Event::user(user.from, user.message))
    }

    fn retain_at_retirement(item: Self::Item) -> Option<Self::Retired> {
        Some(item)
    }
}

impl<B> IngressMode<B> for EntityIngress
where
    B: Behavior,
    B::Event: UserEvent<Addr = BehaviorAddr<B>, Message = BehaviorMessage<B>>,
    LocalIngress<BehaviorAddr<B>, BehaviorMessage<B>>: Send,
{
    type Item = LocalIngress<BehaviorAddr<B>, BehaviorMessage<B>>;
    type Retired = User<BehaviorAddr<B>, BehaviorMessage<B>>;

    fn endpoint(
        mailbox: MailboxRef<Self::Item>,
        admission: Weak<Admission<Self::Item>>,
    ) -> EndpointMailbox<BehaviorAddr<B>, BehaviorMessage<B>> {
        EndpointMailbox::Entity {
            mailbox,
            admission,
            activity: None,
        }
    }

    fn into_event(item: Self::Item, serving: &mut InFlightWorkGuard) -> Option<B::Event> {
        match item {
            LocalIngress::Message { user, work } => {
                *serving = work;
                Some(B::Event::user(user.from, user.message))
            }
            LocalIngress::Fence(publisher) => {
                publisher.complete(Ok(()));
                None
            }
        }
    }

    fn retain_at_retirement(item: Self::Item) -> Option<Self::Retired> {
        match item {
            LocalIngress::Message { user, work: _ } => Some(user),
            LocalIngress::Fence(publisher) => {
                publisher.complete(Err(FenceFailure::Acknowledgement));
                None
            }
        }
    }
}

impl<B, M> LocalInbox<B, M>
where
    B: Behavior,
    M: IngressMode<B>,
{
    pub(in crate::local) fn new(consumer: Consumer<B::Event, M::Item>) -> Self {
        Self {
            consumer: Some(consumer),
            serving: ResidentActivity::begin_work(None),
            mode: PhantomData,
        }
    }

    /// Take the event `item` carries. Its resident counts as busy until
    /// [`Self::finish_serving`].
    pub(in crate::local) fn serve(&mut self, item: M::Item) -> Option<B::Event> {
        M::into_event(item, &mut self.serving)
    }

    /// The last served event has been processed completely.
    pub(in crate::local) fn finish_serving(&mut self) {
        self.serving = ResidentActivity::begin_work(None);
    }

    pub(in crate::local) async fn recv(&mut self) -> Option<Received<B::Event, M::Item>> {
        self.consumer
            .as_mut()
            .expect("active local inbox retains its consumer")
            .recv()
            .await
    }

    pub(in crate::local) async fn recv_source(&mut self) -> Option<B::Event> {
        self.consumer
            .as_mut()
            .expect("active local inbox retains its consumer")
            .recv_control()
            .await
    }

    pub(in crate::local) fn drain(&mut self) -> Option<Drained<B::Event, M::Retired>> {
        self.consumer.take().map(collect_retired_ingress::<B, M>)
    }
}

impl<B, M> Drop for LocalInbox<B, M>
where
    B: Behavior,
    M: IngressMode<B>,
{
    fn drop(&mut self) {
        drop(self.drain());
    }
}

impl<U> Admission<U> {
    pub(crate) fn new(owner: MailboxOwner<U>) -> Self {
        Self {
            owner: Mutex::new(Some(owner)),
        }
    }

    pub(in crate::local) fn close_from_endpoint(admission: &Weak<Self>) -> AdmissionClosure {
        match admission.upgrade() {
            Some(admission) => admission.close(),
            None => AdmissionClosure::AlreadyClosed,
        }
    }

    pub(crate) fn close(&self) -> AdmissionClosure {
        // Native close can wake waiters synchronously.
        let owner = self
            .owner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        owner.map_or(AdmissionClosure::AlreadyClosed, |owner| {
            owner.close_admission();
            AdmissionClosure::Closed
        })
    }
}

/// Shared access to one affine Communication admission owner.
///
/// The active environment holds the only strong reference. Actor references
/// hold a weak reference so they cannot keep admission open; the one exception
/// is [`EndpointMailbox::Owned`], whose references are themselves the owners.
/// Closing takes the owner exactly once; dropping the final strong reference
/// closes it through Communication's `MailboxOwner` drop law.
pub(crate) struct Admission<U> {
    owner: Mutex<Option<MailboxOwner<U>>>,
}

#[must_use = "admission closure reports whether this call won the transition"]
pub(crate) enum AdmissionClosure {
    Closed,
    AlreadyClosed,
}

pub(crate) enum LocalIngress<A, M> {
    Message {
        user: User<A, M>,
        /// Taken before the message was enqueued, so a resident with a queued
        /// message is never found idle.
        work: InFlightWorkGuard,
    },
    Fence(Publisher<Result<(), FenceFailure>>),
}

impl<A, M> LocalIngress<A, M> {
    /// The message of an ingress the mailbox refused.
    pub(in crate::local) fn into_message(self) -> Option<M> {
        match self {
            Self::Message { user, .. } => Some(user.message),
            Self::Fence(_) => None,
        }
    }
}

pub(crate) struct StandardIngress;

pub(crate) struct EntityIngress;

pub(crate) enum EndpointMailbox<A, M> {
    Standard {
        mailbox: MailboxRef<User<A, M>>,
        admission: Weak<Admission<User<A, M>>>,
    },
    Entity {
        mailbox: MailboxRef<LocalIngress<A, M>>,
        admission: Weak<Admission<LocalIngress<A, M>>>,
        activity: Option<Arc<ResidentActivity>>,
    },
    /// An endpoint whose references keep the mailbox open. Admission closes
    /// when the last clone is dropped.
    Owned {
        mailbox: MailboxRef<User<A, M>>,
        admission: Arc<Admission<User<A, M>>>,
    },
}

pub(in crate::local) fn collect_retired_ingress<B, M>(
    consumer: Consumer<B::Event, M::Item>,
) -> Drained<B::Event, M::Retired>
where
    B: Behavior,
    M: IngressMode<B>,
{
    let Drained {
        control,
        high,
        normal,
    } = consumer.drain();
    let retain = |lane: Vec<M::Item>| {
        lane.into_iter()
            .filter_map(M::retain_at_retirement)
            .collect()
    };
    Drained {
        control,
        high: retain(high),
        normal: retain(normal),
    }
}

/// One unread prefix from both user lanes, in the order the mailbox would have
/// served them: every high message precedes the normal ones.
pub(crate) fn in_service_order<U>(mut high: Vec<U>, normal: Vec<U>) -> Vec<U> {
    high.extend(normal);
    high
}

pub(in crate::local) struct LocalInbox<B, M>
where
    B: Behavior,
    M: IngressMode<B>,
{
    consumer: Option<Consumer<B::Event, M::Item>>,
    serving: InFlightWorkGuard,
    mode: PhantomData<fn() -> M>,
}

#[cfg(test)]
mod tests {
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use communication::{Capacity, Config, Mailbox, mailbox_channel};

    use super::{Admission, AdmissionClosure};

    struct AdmissionWake {
        admission: Arc<Admission<()>>,
        unlocked_wakes: AtomicUsize,
    }

    impl Wake for AdmissionWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if let Ok(_guard) = self.admission.owner.try_lock() {
                self.unlocked_wakes.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    #[test]
    fn closing_admission_wakes_capacity_waiter_with_mutex_released() {
        let Mailbox {
            control: _control,
            owner,
            actor_ref: mailbox,
            consumer: _consumer,
        } = mailbox_channel::<(), ()>(Config::new(2));
        mailbox.try_send(()).unwrap();
        mailbox.try_send(()).unwrap();
        let admission = Arc::new(Admission::new(owner));
        let notification = Arc::new(AdmissionWake {
            admission: Arc::clone(&admission),
            unlocked_wakes: AtomicUsize::new(0),
        });
        let waker = Waker::from(Arc::clone(&notification));
        let mut context = Context::from_waker(&waker);
        let mut capacity = pin!(mailbox.wait_for_capacity());
        let waiting = capacity.as_mut().poll(&mut context);
        assert!(matches!(waiting, Poll::Pending));
        assert_eq!(notification.unlocked_wakes.load(Ordering::Relaxed), 0);

        let closed = admission.close();

        assert!(matches!(closed, AdmissionClosure::Closed));
        assert_eq!(
            notification.unlocked_wakes.load(Ordering::Relaxed),
            1,
            "native close must wake the capacity waiter with the admission mutex free"
        );
        let capacity = capacity.as_mut().poll(&mut context);
        assert!(matches!(capacity, Poll::Ready(Capacity::Closed)));
    }
}
