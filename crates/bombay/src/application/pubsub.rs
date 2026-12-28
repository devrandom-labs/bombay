//! Keyed publish/subscribe between the actors and tasks of one application
//! ([`App::pubsub`]).

use core::any::type_name;
use core::fmt;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use std::sync::{Arc, Weak};

use behavior::{Here, Inside, MessageProtocol, Never, ReplyRoute, User};
use behavior_actors::discovery::{
    PubSub, PubSubLimit, PubSubLimits, PubSubMessage, PubSubOutcome, Publication, PublicationId,
};
use behavior_actors::{Exit, StopOnShutdown};
use communication::{Consumer, ControlSender, Mailbox, Received, mailbox_channel};

use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::{LaunchError, start_root};
use super::{App, Custody, PreparedApp, RunningApp, StartupContext, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::ExternalActorError;
use crate::launch::dispose_unread;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::local::ingress::{Admission, AdmissionClosure};
use crate::local::mailbox::{MailboxCapacity, MailboxCapacityError};
use crate::local::reply::{CallError, Reply, correlate};
use crate::observe::{Publisher, pair};
use crate::termination::Termination;

/// The protocol one subscription receives.
type Feed<K, P> = MessageProtocol<MailAddr, Publication<K, P>>;
type HubReply<K, P> = Reply<PubSubOutcome<K, P>>;
type Hub<K, P> = PubSub<K, Feed<K, P>, HubReply<K, P>>;
type HubMessage<K, P> = PubSubMessage<K, P, Feed<K, P>, HubReply<K, P>>;
type FeedAdmission<K, P> = Admission<User<MailAddr, Publication<K, P>>>;

/// How one hub of topics `K` and values `P` is bounded.
pub struct PubSubHosting<K, P> {
    limits: PubSubLimits,
    published: PhantomData<fn() -> (K, P)>,
}

impl<K, P> PubSubHosting<K, P> {
    /// Host a hub within `limits`.
    #[must_use]
    pub const fn new(limits: PubSubLimits) -> Self {
        Self {
            limits,
            published: PhantomData,
        }
    }
}

/// [`PubSubLimits::standard`].
impl<K, P> Default for PubSubHosting<K, P> {
    fn default() -> Self {
        Self::new(PubSubLimits::standard())
    }
}

impl<K, P> fmt::Debug for PubSubHosting<K, P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PubSubHosting")
            .field("topic", &type_name::<K>())
            .field("value", &type_name::<P>())
            .field("limits", &self.limits)
            .finish()
    }
}

/// One hub registered by [`App::pubsub`].
pub struct HostedPubSub<K, P> {
    hosting: PubSubHosting<K, P>,
}

impl<K, P> fmt::Debug for HostedPubSub<K, P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedPubSub")
            .field("hosting", &self.hosting)
            .finish()
    }
}

impl<K, P> RegistrationSlot for HostedPubSub<K, P>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    P: Clone + Send + Sync + 'static,
{
    type Key = Self;
    type Started = PubSubRef<K, P>;
    type Start = Standalone;
}

impl<K, P, Identity> StartEntry<Identity> for HostedPubSub<K, P>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    P: Clone + Send + Sync + 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let name = actor_name::<Hub<K, P>>();
        let allocations = custody.host().allocations.clone();
        let address = allocations
            .allocate()
            .map_err(|rejection| LaunchError::Allocation(rejection).of(name))?;
        // Unread subscriptions are disposed, not kept as evidence: the routes
        // inside them would hold their subscribers' mailboxes open.
        let root = start_root(
            name,
            StopOnShutdown::new(Hub::<K, P>::new(self.hosting.limits)),
            dispose_unread,
            custody,
        )
        .await
        .map_err(|refusal| refusal.of(name))?;
        custody.track(root.running);
        Ok(PubSubRef {
            hub: root.endpoint,
            address,
            allocations,
        })
    }
}

/// Subscribes to and publishes on one registered hub.
///
/// Topics exist while they have a subscriber. Nothing here leaves the process,
/// is signed, or is stored; a `TopicPublisher` reaches other nodes.
pub struct PubSubRef<K, P> {
    hub: Endpoint<Hub<K, P>>,
    address: MailAddr,
    allocations: ApplicationAddresses,
}

impl<K, P> Clone for PubSubRef<K, P> {
    fn clone(&self) -> Self {
        Self {
            hub: self.hub.clone(),
            address: self.address,
            allocations: self.allocations.clone(),
        }
    }
}

impl<K, P> fmt::Debug for PubSubRef<K, P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PubSubRef")
            .field("topic", &type_name::<K>())
            .field("value", &type_name::<P>())
            .finish_non_exhaustive()
    }
}

impl<K, P> PubSubRef<K, P>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    P: Clone + Send + Sync + 'static,
{
    /// Subscribe to `topic`; its publications arrive on the returned receiver.
    ///
    /// The receiver holds at least `buffer` unread publications: the size is
    /// rounded up to a power of two, and to two at least. A publication that
    /// finds it full is missed, never waited for. Enough misses in a row end
    /// the subscription, as [`PubSubLimits::slow_subscriber`] says.
    ///
    /// # Errors
    /// [`PubSubError::Refused`] when the hub is at a limit,
    /// [`PubSubError::Buffer`] when `buffer` is larger than any mailbox,
    /// [`PubSubError::Address`] when the application has no address left, and
    /// [`PubSubError::Stopped`] when the hub stopped.
    pub async fn subscribe(
        &self,
        topic: K,
        buffer: NonZeroUsize,
    ) -> Result<PubSubSubscription<K, P>, PubSubError> {
        let capacity = MailboxCapacity::new(buffer.get())?;
        let address = self
            .allocations
            .allocate()
            .map_err(ExternalActorError::Allocation)?;
        let Mailbox {
            control,
            owner,
            actor_ref: mailbox,
            consumer: receiver,
        } = mailbox_channel::<Never, User<MailAddr, Publication<K, P>>>(capacity.config());
        let admission = Arc::new(Admission::new(owner));
        let (termination, observation) = pair();
        // Built before the hub is asked, so that a caller that stops waiting
        // for the answer unsubscribes.
        let subscription = PubSubSubscription {
            receiver,
            control: Some(control),
            admission: Arc::downgrade(&admission),
            termination: Some(termination),
            hub: self.hub.clone(),
            topic: topic.clone(),
            address,
            capacity,
        };
        // The hub gets the only owning route, so the mailbox closes when the
        // hub lets go of it.
        let subscriber = ReplyRoute::Established(
            Endpoint::owned_external(address, mailbox, admission, observation)
                .established_recipient(),
        );
        match self
            .ask(|reply_to| PubSubMessage::Subscribe {
                topic,
                subscriber,
                reply_to,
            })
            .await?
        {
            PubSubOutcome::Subscribed { .. } | PubSubOutcome::AlreadySubscribed { .. } => {
                Ok(subscription)
            }
            PubSubOutcome::SubscriptionRefused { limit, .. } => Err(PubSubError::Refused(limit)),
            PubSubOutcome::Unsubscribed { .. }
            | PubSubOutcome::NotSubscribed { .. }
            | PubSubOutcome::Offered { .. }
            | PubSubOutcome::NoSubscribers { .. }
            | PubSubOutcome::PublicationsExhausted { .. } => {
                unreachable!("the hub answers a subscribe command with a subscription outcome")
            }
        }
    }

    /// Offer `value` to every current subscriber of `topic`, waiting for none
    /// of them.
    ///
    /// # Errors
    /// [`PubSubError::PublicationsExhausted`] when the hub has no publication
    /// id left, and [`PubSubError::Stopped`] when the hub stopped.
    pub async fn publish(&self, topic: K, value: P) -> Result<Published, PubSubError> {
        match self
            .ask(|reply_to| PubSubMessage::Publish {
                topic,
                value,
                reply_to,
            })
            .await?
        {
            PubSubOutcome::Offered {
                publication,
                subscribers,
                ..
            } => Ok(Published::Offered {
                publication,
                subscribers,
            }),
            PubSubOutcome::NoSubscribers { .. } => Ok(Published::NoSubscribers),
            PubSubOutcome::PublicationsExhausted { .. } => Err(PubSubError::PublicationsExhausted),
            PubSubOutcome::Subscribed { .. }
            | PubSubOutcome::AlreadySubscribed { .. }
            | PubSubOutcome::SubscriptionRefused { .. }
            | PubSubOutcome::Unsubscribed { .. }
            | PubSubOutcome::NotSubscribed { .. } => {
                unreachable!("the hub answers a publish command with a publication outcome")
            }
        }
    }

    async fn ask(
        &self,
        command: impl FnOnce(HubReply<K, P>) -> HubMessage<K, P>,
    ) -> Result<PubSubOutcome<K, P>, PubSubError> {
        let (reply, answered) = correlate();
        self.hub
            .send_from(self.address, command(reply))
            .await
            .map_err(|returned| {
                drop(returned);
                PubSubError::Stopped
            })?;
        // A reply dropped with a stopped hub wakes nobody, so the wait also
        // ends with the hub.
        tokio::select! {
            biased;
            answer = answered.answer::<Never>() => match answer {
                Ok(outcome) => Ok(outcome),
                Err(CallError::Declined) => Err(PubSubError::Stopped),
                Err(CallError::Refused(never)) => match never {},
                Err(CallError::Uncertain(never)) => match never {},
            },
            _ended = self.hub.termination() => Err(PubSubError::Stopped),
        }
    }
}

/// Registrations that host a hub of topics `K` and values `P` at position
/// `Index`.
#[diagnostic::on_unimplemented(
    message = "a pub/sub hub of `{P}` by `{K}` was not registered on this `App`",
    label = "no hub of `{P}` by `{K}` is among these registrations",
    note = "register it with `App::new().pubsub(PubSubHosting::<{K}, {P}>::default())` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started hub out of the registration list"
)]
pub trait HasPubSub<K, P, Index>: SelectPubSub<K, P, Index> {}

impl<K, P, Index, Actors: SelectPubSub<K, P, Index>> HasPubSub<K, P, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "a pub/sub hub of `{P}` by `{K}` was not registered on this `App`",
    label = "no hub of `{P}` by `{K}` is among these registrations",
    note = "register it with `App::new().pubsub(PubSubHosting::<{K}, {P}>::default())` before `start`"
)]
pub(crate) trait SelectPubSub<K, P, Index>: StartRegistrations {
    fn pubsub(running: &Self::Running) -> &PubSubRef<K, P>;
}

impl<K, P, Slot, Older> SelectPubSub<K, P, Here> for (Slot, Older)
where
    Slot: RegistrationSlot<Key = HostedPubSub<K, P>, Started = PubSubRef<K, P>>,
    Older: StartRegistrations,
{
    fn pubsub(running: &Self::Running) -> &PubSubRef<K, P> {
        &running.0
    }
}

impl<K, P, Index, Slot, Older> SelectPubSub<K, P, Inside<Index>> for (Slot, Older)
where
    Slot: RegistrationSlot,
    Older: SelectPubSub<K, P, Index>,
{
    fn pubsub(running: &Self::Running) -> &PubSubRef<K, P> {
        Older::pubsub(&running.1)
    }
}

impl<Actors, Store, Identity> App<Actors, Store, Identity> {
    /// Host one bounded in-process hub that offers each value published on a
    /// topic to every subscriber of that topic.
    ///
    /// It replaces a subscriber list kept by hand inside an actor. An
    /// application hosts one hub per pair of topic and value types.
    pub fn pubsub<K, P>(
        self,
        hosting: PubSubHosting<K, P>,
    ) -> App<(HostedPubSub<K, P>, Actors), Store, Identity>
    where
        K: Clone + Eq + Hash + Send + Sync + 'static,
        P: Clone + Send + Sync + 'static,
    {
        App {
            actors: (HostedPubSub { hosting }, self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// The registered hub of topics `K` and values `P`.
    #[must_use]
    pub fn pubsub<K, P, Index>(&self) -> PubSubRef<K, P>
    where
        Actors: HasPubSub<K, P, Index>,
    {
        Actors::pubsub(&self.actors).clone()
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity>
    PreparedApp<Actors, Store, Identity>
{
    /// The registered hub of topics `K` and values `P`.
    #[must_use]
    pub fn pubsub<K, P, Index>(&self) -> PubSubRef<K, P>
    where
        Actors: HasPubSub<K, P, Index>,
    {
        self.inner.pubsub::<K, P, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// The hub of topics `K` and values `P` of an earlier registration.
    #[must_use]
    pub fn pubsub<K, P, Index>(&self) -> PubSubRef<K, P>
    where
        Actors: HasPubSub<K, P, Index>,
    {
        Actors::pubsub(self.actors).clone()
    }
}

/// What became of one published value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "a value published to no subscriber is gone"]
pub enum Published {
    /// Offered to this many subscribers. "Offered" is not "received".
    Offered {
        /// The hub's id of the publication.
        publication: PublicationId,
        /// Subscribers at publication.
        subscribers: NonZeroUsize,
    },
    /// The topic had no subscriber.
    NoSubscribers,
}

/// Why a hub did not take a subscription or a value.
#[derive(Debug, thiserror::Error)]
pub enum PubSubError {
    /// The hub is at one of its limits.
    #[error("the pub/sub hub refused the subscription: {0:?} limit reached")]
    Refused(PubSubLimit),
    /// The hub never reuses a publication id and has none left.
    #[error("the pub/sub hub has issued every publication id")]
    PublicationsExhausted,
    /// The requested buffer is larger than any mailbox.
    #[error("the subscription's buffer is out of range")]
    Buffer(#[from] MailboxCapacityError),
    /// The subscription could not be given an address.
    #[error("the subscription has no address")]
    Address(#[from] ExternalActorError),
    /// The hub stopped before it answered. A value it had already accepted
    /// may have been offered.
    #[error("the pub/sub hub stopped before it answered")]
    Stopped,
}

/// A live subscription to one topic. Dropping it unsubscribes.
#[must_use = "dropping a subscription unsubscribes"]
pub struct PubSubSubscription<K: Clone, P> {
    receiver: Consumer<Never, User<MailAddr, Publication<K, P>>>,
    /// Keeps the control lane open while publications may arrive. Dropped at
    /// the first end marker, which the receiver yields only once.
    control: Option<ControlSender<Never>>,
    admission: Weak<FeedAdmission<K, P>>,
    /// Completed on drop, which is how the hub learns of a subscriber whose
    /// `Unsubscribe` was lost. It does not keep the mailbox open.
    termination: Option<Publisher<Termination<MailAddr>>>,
    hub: Endpoint<Hub<K, P>>,
    topic: K,
    address: MailAddr,
    capacity: MailboxCapacity,
}

impl<K: Clone, P> PubSubSubscription<K, P> {
    /// The next publication, or `None` once the subscription ended and
    /// everything already admitted has been read.
    ///
    /// It ends when the hub stops, or when the hub evicted this subscriber
    /// for being too slow. Every later call returns `None` at once.
    ///
    /// A gap in [`Publication::ordinal`] is the number of publications this
    /// subscription missed. Dropping the future loses no publication.
    pub async fn recv(&mut self) -> Option<Publication<K, P>> {
        match self.receiver.recv().await? {
            Received::User { item, .. } => Some(item.message),
            Received::UserLaneClosed => {
                self.control = None;
                None
            }
            Received::Control(never) => match never {},
        }
    }
}

impl<K: Clone, P> Drop for PubSubSubscription<K, P> {
    fn drop(&mut self) {
        if let Some(admission) = self.admission.upgrade() {
            match admission.close() {
                AdmissionClosure::Closed | AdmissionClosure::AlreadyClosed => {}
            }
        }
        if let Some(termination) = self.termination.take() {
            termination.complete(Ok(Exit::Normal));
        }
        let (reply_to, _unread) = correlate();
        let unsubscribe = PubSubMessage::Unsubscribe {
            topic: self.topic.clone(),
            subscriber: self.address,
            reply_to,
        };
        // A full mailbox may lose this: the hub then removes the subscriber
        // when it observes the termination completed above.
        drop(self.hub.try_send_from(self.address, unsubscribe));
    }
}

impl<K: Clone + fmt::Debug, P> fmt::Debug for PubSubSubscription<K, P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PubSubSubscription")
            .field("topic", &self.topic)
            .field("buffer", &self.capacity.get())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "../../tests/application_whitebox/pubsub.rs"]
mod tests;
