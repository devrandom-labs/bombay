use crate::observe::Publisher;
use behavior::{Behavior, BehaviorAddr, BehaviorMessage, User, UserEvent};
use communication::{Consumer, Drained, MailboxOwner, MailboxRef, Received};
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError, Weak};

/// Lock-free monotonic residency activity and per-entity in-flight work tracker
/// for entity idle passivation (`B14`, `B15`, `H-1`).
pub(crate) struct ResidentActivity {
    epoch: tokio::time::Instant,
    last_activity_nanos: AtomicU64,
    in_flight: AtomicUsize,
}

#[cfg(feature = "durable")]
pub(crate) struct InFlightWorkGuard(Option<Arc<ResidentActivity>>);

#[cfg(feature = "durable")]
impl Drop for InFlightWorkGuard {
    fn drop(&mut self) {
        if let Some(activity) = &self.0 {
            activity.touch();
            activity.in_flight.fetch_sub(1, Ordering::Release);
        }
    }
}

impl ResidentActivity {
    pub(crate) fn new() -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
            last_activity_nanos: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
        }
    }

    #[cfg(feature = "durable")]
    pub(crate) fn begin_work(activity: Option<&Arc<Self>>) -> InFlightWorkGuard {
        if let Some(tracker) = activity {
            tracker.in_flight.fetch_add(1, Ordering::AcqRel);
            tracker.touch();
        }
        InFlightWorkGuard(activity.cloned())
    }

    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.in_flight.load(Ordering::Acquire) > 0
    }

    pub(crate) fn touch(&self) {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.epoch);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.last_activity_nanos.fetch_max(nanos, Ordering::Release);
    }

    pub(crate) fn deadline(&self, idle_after: Duration) -> tokio::time::Instant {
        let nanos = self.last_activity_nanos.load(Ordering::Acquire);
        self.epoch + Duration::from_nanos(nanos) + idle_after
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
        }
    }
}

impl<A, M> EndpointMailbox<A, M> {
    pub(in crate::local) fn close_admission(&self) -> AdmissionClosure {
        match self {
            Self::Standard { admission, .. } => Admission::close_from_endpoint(admission),
            Self::Entity { admission, .. } => Admission::close_from_endpoint(admission),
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

    fn into_event(item: Self::Item) -> Option<B::Event>;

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

    fn into_event(user: Self::Item) -> Option<B::Event> {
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

    fn into_event(item: Self::Item) -> Option<B::Event> {
        match item {
            LocalIngress::Message(user) => Some(B::Event::user(user.from, user.message)),
            LocalIngress::Fence(publisher) => {
                publisher.complete(Ok(()));
                None
            }
        }
    }

    fn retain_at_retirement(item: Self::Item) -> Option<Self::Retired> {
        match item {
            LocalIngress::Message(user) => Some(user),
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
            mode: PhantomData,
        }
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
/// hold a weak reference so they cannot keep admission open. Closing takes the
/// owner exactly once; dropping the final strong reference closes it through
/// Communication's `MailboxOwner` drop law.
pub(crate) struct Admission<U> {
    owner: Mutex<Option<MailboxOwner<U>>>,
}

#[must_use = "admission closure reports whether this call won the transition"]
pub(crate) enum AdmissionClosure {
    Closed,
    AlreadyClosed,
}

pub(crate) enum LocalIngress<A, M> {
    Message(User<A, M>),
    Fence(Publisher<Result<(), FenceFailure>>),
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
}

pub(in crate::local) fn collect_retired_ingress<B, M>(
    consumer: Consumer<B::Event, M::Item>,
) -> Drained<B::Event, M::Retired>
where
    B: Behavior,
    M: IngressMode<B>,
{
    let Drained { control, user } = consumer.drain();
    let user = user
        .into_iter()
        .filter_map(M::retain_at_retirement)
        .collect();
    Drained { control, user }
}

pub(in crate::local) struct LocalInbox<B, M>
where
    B: Behavior,
    M: IngressMode<B>,
{
    consumer: Option<Consumer<B::Event, M::Item>>,
    mode: PhantomData<fn() -> M>,
}

#[cfg(test)]
mod tests {
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use communication::{Capacity, Config, mailbox_channel};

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
        let (_control, owner, mailbox, _consumer) = mailbox_channel::<(), ()>(Config::new(2));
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
