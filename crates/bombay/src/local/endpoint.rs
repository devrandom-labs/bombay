use crate::address::MailAddr;
use crate::local::ingress::{
    Admission, AdmissionClosure, EndpointMailbox, FenceFailure, LocalIngress, ResidentActivity,
};
use crate::local::reply::{CallError, Reply, correlate};
use crate::observe::{Observation, affine_pair};
use crate::termination::ActorRetirementReport;
use crate::termination::Termination;
use behavior::{
    Behavior, EndpointAddress, EstablishedRecipient, Ingress, InjectEvent, InterpretEstablished,
    Protocol, User,
};
use behavior_actors::{ShutdownRejection, ShutdownRequested};
use bombay_address::AddressSpace;
use communication::{
    ControlClosed, ControlSender, MailboxRef, TrySendError, UserClosed, UserOccupancy, UserPriority,
};
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use std::sync::{Arc, Weak};

/// The exact live actor references indexed by a protocol's address.
#[doc(hidden)]
pub type ActorSpace<P> = AddressSpace<<P as Protocol>::Addr, ActorRef<P>>;

impl EndpointAddress for MailAddr {
    type Established<P>
        = ActorRef<P>
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = InstalledActor<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.recipient()
    }

    fn address<P>(endpoint: &Self::Established<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        endpoint.address()
    }
}

impl<P> fmt::Debug for ActorRef<P>
where
    P: Protocol,
    P::Addr: fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActorRef")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl<B> fmt::Debug for InstalledActor<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InstalledActor")
            .field("recipient", &self.recipient)
            .finish_non_exhaustive()
    }
}

impl<B> Clone for InstalledActor<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn clone(&self) -> Self {
        Self {
            recipient: self.recipient.clone(),
            control: self.control.clone(),
            retirement: self.retirement.clone(),
            behavior: PhantomData,
        }
    }
}

impl<B> InstalledActor<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    pub(crate) fn new(
        recipient: ActorRef<B::Protocol>,
        control: ControlSender<B::Event>,
        retirement: Observation<ActorRetirementReport>,
    ) -> Self {
        Self {
            recipient,
            control,
            retirement,
            behavior: PhantomData,
        }
    }

    /// Observe the runtime's joined-retirement assessment for this exact child.
    ///
    /// Independent waits share the same published report. Cancelling one wait
    /// does not consume it or cancel another observer. This proves a different
    /// fact from ordinary termination and grants no additional stop authority.
    pub fn retirement(&self) -> impl Future<Output = ActorRetirementReport> + use<B> {
        let retirement = self.retirement.clone();
        async move { retirement.await }
    }

    pub(crate) fn recipient(&self) -> ActorRef<B::Protocol> {
        self.recipient.clone()
    }

    /// Request orderly shutdown of this exact installed child.
    ///
    /// This synchronous operation closes new user admission, then submits the
    /// existing shutdown event. Previously acquired messages retain their
    /// existing rights. It does not wait for mailbox capacity.
    ///
    /// Success establishes control submission only. Observe [`Self::retirement`]
    /// for the runtime's joined-retirement assessment. Application-owned
    /// services must check caller authority before requesting shutdown.
    /// Behaviors represent shutdown in `Actions`; do not call this in a fold.
    ///
    /// # Errors
    ///
    /// Returns [`ShutdownRejection::AlreadyStopped`] when termination is known,
    /// otherwise [`ShutdownRejection::AlreadyStopping`] when admission or the
    /// control lane is unavailable. Rejection does not reopen user admission.
    ///
    /// # Panics
    ///
    /// Event injection or registered mailbox wakers can unwind after admission
    /// closes or after the control event is submitted. Such partial effects are
    /// not rolled back; unwinding proves neither refusal nor completed retirement.
    pub fn request_shutdown<TargetPath>(
        &self,
        ingress: Ingress<ShutdownRequested, TargetPath>,
    ) -> Result<(), ShutdownRejection>
    where
        B::Event: InjectEvent<ShutdownRequested, TargetPath>,
    {
        request_actor_shutdown(&self.recipient, &self.control, ingress)
    }
}

impl<P: Protocol> Clone for ActorRef<P> {
    fn clone(&self) -> Self {
        Self {
            address: self.address,
            endpoint: self.endpoint.clone(),
            termination: self.termination.clone(),
            protocol: PhantomData,
        }
    }
}

impl<P: Protocol> PartialEq for ActorRef<P> {
    fn eq(&self, other: &Self) -> bool {
        match (&self.endpoint, &other.endpoint) {
            (
                EndpointMailbox::Standard {
                    admission: left, ..
                },
                EndpointMailbox::Standard {
                    admission: right, ..
                },
            ) => Weak::ptr_eq(left, right),
            (
                EndpointMailbox::Entity {
                    admission: left, ..
                },
                EndpointMailbox::Entity {
                    admission: right, ..
                },
            ) => Weak::ptr_eq(left, right),
            (
                EndpointMailbox::Owned {
                    admission: left, ..
                },
                EndpointMailbox::Owned {
                    admission: right, ..
                },
            ) => Arc::ptr_eq(left, right),
            (
                EndpointMailbox::Standard { .. },
                EndpointMailbox::Entity { .. } | EndpointMailbox::Owned { .. },
            )
            | (
                EndpointMailbox::Entity { .. },
                EndpointMailbox::Standard { .. } | EndpointMailbox::Owned { .. },
            )
            | (
                EndpointMailbox::Owned { .. },
                EndpointMailbox::Standard { .. } | EndpointMailbox::Entity { .. },
            ) => false,
        }
    }
}

impl<P: Protocol> Eq for ActorRef<P> {}

impl<P: Protocol> ActorRef<P> {
    pub(in crate::local) fn new(
        address: P::Addr,
        endpoint: EndpointMailbox<P::Addr, P::Msg>,
        termination: Observation<Termination<P::Addr>>,
    ) -> Self {
        Self {
            address,
            endpoint,
            termination,
            protocol: PhantomData,
        }
    }

    pub(crate) fn external(
        address: P::Addr,
        mailbox: MailboxRef<User<P::Addr, P::Msg>>,
        admission: Weak<Admission<User<P::Addr, P::Msg>>>,
        termination: Observation<Termination<P::Addr>>,
    ) -> Self {
        Self {
            address,
            endpoint: EndpointMailbox::Standard { mailbox, admission },
            termination,
            protocol: PhantomData,
        }
    }

    /// An external endpoint whose clones keep its own admission open.
    ///
    /// For a mailbox whose reader wants the end of stream when the last sender
    /// lets go. An ordinary actor's admission never travels in its references.
    pub(crate) fn owned_external(
        address: P::Addr,
        mailbox: MailboxRef<User<P::Addr, P::Msg>>,
        admission: Arc<Admission<User<P::Addr, P::Msg>>>,
        termination: Observation<Termination<P::Addr>>,
    ) -> Self {
        Self {
            address,
            endpoint: EndpointMailbox::Owned { mailbox, admission },
            termination,
            protocol: PhantomData,
        }
    }

    /// Observe the retained terminal result of this exact incarnation.
    ///
    /// Every clone refers to the same one-publication fact. Resolving a later
    /// actor at the same address produces a different observation.
    ///
    /// # Errors
    ///
    /// Resolves to the exact crash when this incarnation terminates
    /// abnormally; normal exits retain their typed exit reason.
    pub fn termination(&self) -> impl Future<Output = Termination<P::Addr>> + use<P> {
        let observation = self.termination.clone();
        async move { observation.await }
    }

    pub(crate) fn termination_observation(&self) -> Observation<Termination<P::Addr>> {
        self.termination.clone()
    }

    pub(crate) fn shutdown_rejection(&self) -> ShutdownRejection {
        if self.termination.try_get().is_some() {
            ShutdownRejection::AlreadyStopped
        } else {
            ShutdownRejection::AlreadyStopping
        }
    }

    /// The typed address of this exact actor reference.
    #[must_use]
    pub const fn address(&self) -> P::Addr {
        self.address
    }

    /// Point-in-time occupancy of this endpoint's normal lane, read from the
    /// lane's own ticket counters. `None` once the mailbox stopped admitting.
    pub(crate) fn occupancy(&self) -> Option<UserOccupancy> {
        match &self.endpoint {
            EndpointMailbox::Standard { mailbox, .. } | EndpointMailbox::Owned { mailbox, .. } => {
                mailbox.occupancy()
            }
            EndpointMailbox::Entity { mailbox, .. } => mailbox.occupancy(),
        }
    }

    pub(crate) fn with_entity_activity(
        mut self,
        resident_activity: Option<Arc<ResidentActivity>>,
    ) -> Self {
        if let EndpointMailbox::Entity { activity, .. } = &mut self.endpoint {
            *activity = resident_activity;
        }
        self
    }

    /// Admit one user message from an explicitly supplied typed origin through
    /// the behavior's complete event sum.
    ///
    /// This reference resolves only the target. It does not claim, host, or
    /// validate `from`; the external boundary that owns that identity must
    /// supply it truthfully.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] with the original message when this incarnation's
    /// user lane is no longer live.
    pub async fn send_from(&self, from: P::Addr, message: P::Msg) -> Result<(), SendError<P::Msg>> {
        self.send_at(UserPriority::Normal, from, message).await
    }

    /// Admit one user message on the lane `priority`.
    ///
    /// A mailbox without a high lane carries every message on its normal lane.
    /// First-in, first-out order per sender holds within one lane only.
    pub(crate) async fn send_at(
        &self,
        priority: UserPriority,
        from: P::Addr,
        message: P::Msg,
    ) -> Result<(), SendError<P::Msg>> {
        match &self.endpoint {
            EndpointMailbox::Standard { mailbox, .. } | EndpointMailbox::Owned { mailbox, .. } => {
                let user = User::new(from, message);
                match high_lane(mailbox, priority) {
                    Some(high) => high.send(user).await,
                    None => mailbox.send(user).await,
                }
                .map_err(SendError::from_standard_rejection)
            }
            EndpointMailbox::Entity {
                mailbox, activity, ..
            } => {
                let ingress = LocalIngress::Message {
                    user: User::new(from, message),
                    work: ResidentActivity::begin_work(activity.as_ref()),
                };
                match high_lane(mailbox, priority) {
                    Some(high) => high.send(ingress).await,
                    None => mailbox.send(ingress).await,
                }
                .map_err(SendError::from_entity_rejection)
            }
        }
    }

    /// Admit one correlated call from an explicitly supplied typed origin and
    /// wait for the responder's terminal answer.
    ///
    /// `build` receives this attempt's fresh [`Reply`] and forms the command.
    /// Like [`Self::send_from`], this reference resolves only the target and
    /// does not claim, host, or validate `from`.
    ///
    /// The call stays pending while the responder retains or forwards the
    /// token, including after target termination when unread input or state
    /// still holds it. Dropping the future after admission surrenders only
    /// reply observation; it cannot recall the accepted command or undo its
    /// effects. Select a deadline with `tokio::time::timeout` when the caller
    /// needs one; expiry provides no non-execution result.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Refused`] with the native [`SendError`] and the
    /// complete original command when this incarnation's user lane is no
    /// longer live, or [`CallError::Declined`] when the responder declines.
    pub async fn call<Value>(
        &self,
        from: P::Addr,
        build: impl FnOnce(Reply<Value>) -> P::Msg,
    ) -> Result<Value, CallError<SendError<P::Msg>>> {
        let (reply, awaited) = correlate();
        self.send_from(from, build(reply))
            .await
            .map_err(CallError::Refused)?;
        awaited.answer().await
    }

    pub(crate) fn try_send_from(
        &self,
        from: P::Addr,
        message: P::Msg,
    ) -> Result<(), TrySendError<P::Msg>> {
        self.try_send_at(UserPriority::Normal, from, message)
    }

    /// Attempt one user message on the lane `priority` without waiting. The
    /// lane is chosen as in [`Self::send_at`].
    pub(crate) fn try_send_at(
        &self,
        priority: UserPriority,
        from: P::Addr,
        message: P::Msg,
    ) -> Result<(), TrySendError<P::Msg>> {
        match &self.endpoint {
            EndpointMailbox::Standard { mailbox, .. } | EndpointMailbox::Owned { mailbox, .. } => {
                let user = User::new(from, message);
                match high_lane(mailbox, priority) {
                    Some(high) => high.try_send(user),
                    None => mailbox.try_send(user),
                }
                .map_err(|rejected| match rejected {
                    TrySendError::Full(user) => TrySendError::Full(user.message),
                    TrySendError::Closed(user) => TrySendError::Closed(user.message),
                })
            }
            EndpointMailbox::Entity {
                mailbox, activity, ..
            } => {
                let ingress = LocalIngress::Message {
                    user: User::new(from, message),
                    work: ResidentActivity::begin_work(activity.as_ref()),
                };
                match high_lane(mailbox, priority) {
                    Some(high) => high.try_send(ingress),
                    None => mailbox.try_send(ingress),
                }
                .map_err(|rejected| match rejected {
                    TrySendError::Full(LocalIngress::Message { user, .. }) => {
                        TrySendError::Full(user.message)
                    }
                    TrySendError::Closed(LocalIngress::Message { user, .. }) => {
                        TrySendError::Closed(user.message)
                    }
                    TrySendError::Full(LocalIngress::Fence(_))
                    | TrySendError::Closed(LocalIngress::Fence(_)) => {
                        unreachable!("ordinary ActorRef delivery creates only message ingress")
                    }
                })
            }
        }
    }

    pub(crate) async fn fence(&self) -> Result<(), FenceFailure> {
        let EndpointMailbox::Entity { mailbox, .. } = &self.endpoint else {
            return Err(FenceFailure::Enqueue);
        };
        // Order holds within one lane only, so each lane is fenced on its own.
        if let Some(high) = high_lane(mailbox, UserPriority::High) {
            fence_lane(&high).await?;
        }
        fence_lane(mailbox).await
    }

    #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
    pub(crate) async fn interrupted_fence<B>(&self) -> Result<(), FenceFailure>
    where
        B: behavior::Behavior<Protocol = P>,
        crate::local::ingress::EntityIngress:
            crate::local::ingress::IngressMode<B, Item = LocalIngress<P::Addr, P::Msg>>,
    {
        let (publisher, observation) = affine_pair();
        let fence = LocalIngress::Fence(publisher);
        drop(<crate::local::ingress::EntityIngress as crate::local::ingress::IngressMode<B>>::retain_at_retirement(fence));
        observation.await
    }
}

impl<P> ActorRef<P>
where
    P: Protocol<Addr = MailAddr>,
{
    /// Issue the exact recipient for this installed incarnation.
    ///
    /// The capability retains this endpoint directly. It performs no address
    /// lookup and never retargets to a replacement at the same logical
    /// address.
    #[must_use]
    pub fn established_recipient(&self) -> EstablishedRecipient<P> {
        EstablishedRecipient::issued(self.clone())
    }
}

/// Wait until the actor has taken everything already queued on one lane.
async fn fence_lane<A, M>(lane: &MailboxRef<LocalIngress<A, M>>) -> Result<(), FenceFailure> {
    let (publisher, observation) = affine_pair();
    if lane.send(LocalIngress::Fence(publisher)).await.is_err() {
        return Err(FenceFailure::Enqueue);
    }
    observation.await
}

impl<M> fmt::Debug for SendError<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("SendError").finish_non_exhaustive()
    }
}

impl<M> SendError<M> {
    /// Recover the exact message rejected by the closed actor reference.
    #[must_use]
    pub fn into_message(self) -> M {
        self.0
    }

    fn from_standard_rejection<A>(rejected: UserClosed<User<A, M>>) -> Self {
        let UserClosed(user) = rejected;
        Self(user.message)
    }

    fn from_entity_rejection<A>(rejected: UserClosed<LocalIngress<A, M>>) -> Self {
        let UserClosed(LocalIngress::Message { user, .. }) = rejected else {
            unreachable!("ordinary ActorRef delivery creates only message ingress");
        };
        Self(user.message)
    }
}

impl<P> InterpretEstablished<P> for ExtractLocalEndpoint
where
    P: Protocol<Addr = MailAddr>,
{
    type Output = ActorRef<P>;

    fn interpret_established(&mut self, endpoint: ActorRef<P>) -> Self::Output {
        endpoint
    }
}

/// A non-owning, protocol-indexed user-lane capability.
///
/// The Communication anchor cannot keep or resurrect an actor. Indexing by
/// `P` preserves destination protocol identity independently of the concrete
/// behavior or transparent wrappers currently implementing it.
/// Equality identifies the exact endpoint, including after closure. Clones
/// compare equal; equal logical addresses in different application namespaces
/// or fresh incarnations do not. Comparison does not keep the actor alive.
pub struct ActorRef<P: Protocol> {
    address: P::Addr,
    endpoint: EndpointMailbox<P::Addr, P::Msg>,
    termination: Observation<Termination<P::Addr>>,
    protocol: PhantomData<fn() -> P>,
}

/// One installed incarnation's message endpoint and exact behavior control.
///
/// The runtime issues this value only after committing the child's binding.
pub struct InstalledActor<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    recipient: ActorRef<B::Protocol>,
    control: ControlSender<B::Event>,
    retirement: Observation<ActorRetirementReport>,
    behavior: PhantomData<fn() -> B>,
}

/// The high lane of `mailbox` when `priority` asks for it and it exists.
fn high_lane<Item>(mailbox: &MailboxRef<Item>, priority: UserPriority) -> Option<MailboxRef<Item>> {
    match priority {
        UserPriority::High => mailbox.high(),
        UserPriority::Normal => None,
    }
}

pub(crate) fn request_actor_shutdown<P: Protocol, E, TargetPath>(
    recipient: &ActorRef<P>,
    control: &ControlSender<E>,
    ingress: Ingress<ShutdownRequested, TargetPath>,
) -> Result<(), ShutdownRejection>
where
    E: InjectEvent<ShutdownRequested, TargetPath>,
{
    if recipient.termination.try_get().is_some() {
        return Err(ShutdownRejection::AlreadyStopped);
    }
    match recipient.endpoint.close_admission() {
        AdmissionClosure::Closed => {}
        AdmissionClosure::AlreadyClosed => return Err(recipient.shutdown_rejection()),
    }
    control
        .send(ingress.event(ShutdownRequested))
        .map_err(|ControlClosed(_shutdown_event)| recipient.shutdown_rejection())
}

/// Exact user payload rejected because the incarnation is no longer live.
#[derive(thiserror::Error)]
#[error("actor reference is closed")]
pub struct SendError<M>(M);

pub(crate) struct ExtractLocalEndpoint;

#[cfg(test)]
mod delivery_rejection {
    use crate::address::MailAddr;
    use crate::local::ingress::{
        Admission, AdmissionClosure, EndpointMailbox, LocalIngress, ResidentActivity,
    };
    use crate::local::mailbox::MailboxCapacity;
    use crate::observe;
    use behavior::{MessageProtocol, Never, User};
    use communication::{
        Config, Mailbox, Received, TrySendError, UserClosed, UserPriority, mailbox_channel,
    };
    use std::sync::Arc;

    use super::{ActorRef, SendError};

    #[tokio::test]
    async fn exact_entity_endpoint_keeps_full_and_closed_originals_and_ordered_prefix() {
        let Mailbox {
            control,
            owner,
            actor_ref: mailbox,
            consumer: mut receiver,
        } = mailbox_channel::<Never, LocalIngress<MailAddr, Box<[u8]>>>(Config::new(2));
        let admission = Arc::new(Admission::new(owner));
        let (termination_publication, termination) = observe::pair();
        let endpoint = ActorRef::<MessageProtocol<MailAddr, Box<[u8]>>>::new(
            MailAddr(211),
            EndpointMailbox::Entity {
                mailbox,
                admission: Arc::downgrade(&admission),
                activity: None,
            },
            termination,
        );
        let origin = MailAddr(223);
        let first = vec![11, 13].into_boxed_slice();
        let first_allocation = first.as_ptr();
        let second = vec![17, 19].into_boxed_slice();
        let second_allocation = second.as_ptr();
        let first_admitted = endpoint.try_send_from(origin, first);
        let second_admitted = endpoint.try_send_from(origin, second);
        assert!(first_admitted.is_ok());
        assert!(second_admitted.is_ok());
        let original = vec![23, 29].into_boxed_slice();
        let original_allocation = original.as_ptr();
        let full = endpoint.try_send_from(origin, original);
        let original = match full {
            Err(TrySendError::Full(original)) => original,
            Err(TrySendError::Closed(_)) => panic!("live Entity mailbox pressure is not closure"),
            Ok(()) => panic!("the full Entity mailbox cannot accept another message"),
        };
        assert_eq!(original.as_ref(), [23, 29]);
        assert_eq!(original.as_ptr(), original_allocation);
        let closed = admission.close();
        assert!(matches!(closed, AdmissionClosure::Closed));
        let refused = endpoint.try_send_from(origin, original);
        let original = match refused {
            Err(TrySendError::Closed(original)) => original,
            Err(TrySendError::Full(_)) => panic!("Entity closure wins over remaining pressure"),
            Ok(()) => panic!("closed Entity admission cannot accept a message"),
        };
        assert_eq!(original.as_ref(), [23, 29]);
        assert_eq!(original.as_ptr(), original_allocation);
        let replayed = endpoint.try_send_from(origin, original);
        let original = match replayed {
            Err(TrySendError::Closed(original)) => original,
            Err(TrySendError::Full(_)) => panic!("Entity closure remains final on replay"),
            Ok(()) => panic!("replay cannot reopen the exact Entity mailbox"),
        };
        assert_eq!(original.as_ref(), [23, 29]);
        assert_eq!(original.as_ptr(), original_allocation);
        drop(original);
        for (allocation, bytes) in [(first_allocation, [11, 13]), (second_allocation, [17, 19])] {
            let accepted_ingress = receiver.recv().await;
            let Some(Received::User {
                item: LocalIngress::Message { user, .. },
                ..
            }) = accepted_ingress
            else {
                panic!("each original Entity prefix message survives before closure");
            };
            assert_eq!(user.from, origin);
            assert_eq!(user.message.as_ref(), bytes);
            assert_eq!(user.message.as_ptr(), allocation);
        }
        let closed = receiver.recv().await;
        assert!(matches!(closed, Some(Received::UserLaneClosed)));
        drop(control);
        let exhausted = receiver.recv().await;
        assert!(exhausted.is_none());
        // This primitive projection test supplies no actor termination fact.
        drop((endpoint, admission, receiver, termination_publication));
    }

    #[test]
    fn rejected_user_delivery_recovers_the_exact_owned_payload() {
        let payload = String::from("application-owned-payload");
        let rejected = UserClosed(LocalIngress::Message {
            user: User::new(MailAddr(7), payload),
            work: ResidentActivity::begin_work(None),
        });

        let error = SendError::from_entity_rejection(rejected);
        assert_eq!(format!("{error:?}"), "SendError { .. }");

        let rejected_message = error.into_message();
        assert_eq!(rejected_message, "application-owned-payload");
    }

    #[tokio::test]
    async fn a_queued_message_keeps_its_resident_busy_until_it_is_dropped() {
        let Mailbox {
            control: _control,
            owner,
            actor_ref,
            mut consumer,
        } = mailbox_channel::<Never, LocalIngress<MailAddr, u64>>(Config::new(2));
        let admission = Arc::new(Admission::new(owner));
        let activity = Arc::new(ResidentActivity::new());
        let (_termination, observation) = observe::pair();
        let endpoint = ActorRef::<MessageProtocol<MailAddr, u64>>::new(
            MailAddr(1),
            EndpointMailbox::Entity {
                mailbox: actor_ref,
                admission: Arc::downgrade(&admission),
                activity: Some(Arc::clone(&activity)),
            },
            observation,
        );
        assert!(!activity.has_in_flight_work());

        assert!(endpoint.try_send_from(MailAddr(2), 1).is_ok());
        assert!(activity.has_in_flight_work());
        let served = consumer.recv().await;
        assert!(activity.has_in_flight_work());
        drop(served);
        assert!(!activity.has_in_flight_work());

        assert!(endpoint.try_send_from(MailAddr(2), 2).is_ok());
        assert!(endpoint.try_send_from(MailAddr(2), 3).is_ok());
        assert!(endpoint.try_send_from(MailAddr(2), 4).is_err());
        drop(consumer.recv().await);
        drop(consumer.recv().await);
        assert!(!activity.has_in_flight_work());
    }

    #[tokio::test]
    async fn a_fence_waits_for_the_messages_queued_on_both_lanes() {
        let capacity = MailboxCapacity::new(4)
            .expect("four slots are in range")
            .prioritized();
        let Mailbox {
            control: _control,
            owner,
            actor_ref,
            mut consumer,
        } = mailbox_channel::<Never, LocalIngress<MailAddr, u64>>(capacity.config());
        let admission = Arc::new(Admission::new(owner));
        let (_termination, observation) = observe::pair();
        let endpoint = ActorRef::<MessageProtocol<MailAddr, u64>>::new(
            MailAddr(1),
            EndpointMailbox::Entity {
                mailbox: actor_ref,
                admission: Arc::downgrade(&admission),
                activity: None,
            },
            observation,
        );
        let sender = MailAddr(2);
        assert!(
            endpoint
                .try_send_at(UserPriority::Normal, sender, 10)
                .is_ok()
        );
        assert!(endpoint.try_send_at(UserPriority::High, sender, 20).is_ok());

        let fenced = endpoint.clone();
        let fence = tokio::spawn(async move { fenced.fence().await });
        let mut served = Vec::new();
        let mut passed = 0;
        while passed < 2 {
            let Some(Received::User { item, .. }) = consumer.recv().await else {
                panic!("the open mailbox carries both messages and both fences");
            };
            match item {
                LocalIngress::Message { user, .. } => served.push(user.message),
                LocalIngress::Fence(publisher) => {
                    passed += 1;
                    assert!(!fence.is_finished());
                    publisher.complete(Ok(()));
                }
            }
        }
        assert_eq!(served, [20, 10]);
        assert_eq!(fence.await.expect("the fence task ends"), Ok(()));
    }
}
