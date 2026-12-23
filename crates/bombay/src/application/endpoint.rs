//! Flat zero-cost message-protocol endpoint projection (`B10`).
//!
//! [`EndpointRef`] addresses a live actor strictly by its message [`Protocol`]
//! rather than its internal behavior wrapper stack
//! (`StopOnShutdown<WithDeadline<WithStash<...>>>`), with zero `Box<dyn>` erasure.

use core::fmt;

use behavior::{EstablishedRecipient, Never, Protocol};

use super::actor::{
    ActorRef, LocalCallError, LocalTrySendError, ProtocolOf, RegisteredActor, closed,
};
use super::answer::CallReply;
use super::registration::{HasActor, StartRegistrations};
use super::{AppIdentity, RunningApp};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ExternalActorError, ExternalTarget, try_send_from};
use crate::local::reply::{CallError, Reply, correlate};

/// Cloneable, zero-`dyn` message endpoint parameterized strictly by [`Protocol`].
///
/// Wrapping an actor's internal behavior in `with_stash`, `with_deadline`,
/// `with_periodic`, or `finalize_on_shutdown` leaves its `Protocol` unchanged,
/// so callers holding `EndpointRef<P>` remain decoupled from internal behavior
/// composition.
pub struct EndpointRef<Proto: Protocol<Addr = MailAddr>> {
    recipient: EstablishedRecipient<Proto>,
    allocations: ApplicationAddresses,
}

impl<Proto: Protocol<Addr = MailAddr>> EndpointRef<Proto> {
    pub(crate) const fn new(
        recipient: EstablishedRecipient<Proto>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            recipient,
            allocations,
        }
    }

    /// Borrow the underlying [`EstablishedRecipient`] capability.
    #[must_use]
    pub const fn recipient(&self) -> &EstablishedRecipient<Proto> {
        &self.recipient
    }

    /// Consume this handle and return its [`EstablishedRecipient`] capability.
    #[must_use]
    pub fn into_recipient(self) -> EstablishedRecipient<Proto> {
        self.recipient
    }
}

impl<Proto> EndpointRef<Proto>
where
    Proto: Protocol<Addr = MailAddr>,
    Proto::Msg: Send + 'static,
{
    fn origin(&self) -> Result<MailAddr, LocalCallError> {
        self.allocations.allocate().map_err(|rejection| {
            LocalCallError::Allocation(ExternalActorError::Allocation(rejection))
        })
    }

    /// Deliver one protocol message from a fresh local caller identity.
    ///
    /// # Errors
    /// Returns [`LocalCallError::Allocation`] or [`LocalCallError::Closed`],
    /// both proving the target actor did not receive the message.
    pub async fn send(&self, message: Proto::Msg) -> Result<(), LocalCallError> {
        let origin = self.origin()?;
        self.recipient
            .send_from(origin, message)
            .await
            .map_err(closed)
    }

    /// Attempt delivery from a fresh local caller identity without waiting for
    /// mailbox capacity.
    ///
    /// Success proves mailbox admission, not processing. For external
    /// boundaries only (a `Service`, an Axum route, an orchestrator), never
    /// inside a `Behavior` transition.
    ///
    /// # Errors
    /// Returns [`LocalTrySendError`] with the original message. Every variant
    /// proves the target actor did not receive it.
    pub fn try_send(&self, message: Proto::Msg) -> Result<(), LocalTrySendError<Proto::Msg>> {
        let origin = match self.allocations.allocate() {
            Ok(origin) => origin,
            Err(rejection) => return Err(LocalTrySendError::unallocated(message, rejection)),
        };
        Ok(try_send_from(&self.recipient, origin, message)?)
    }

    /// Deliver the message `build` constructs around a [`Reply`] and await its
    /// correlated answer.
    ///
    /// # Errors
    /// Returns [`LocalCallError::Allocation`] or [`LocalCallError::Closed`]
    /// when undelivered, or [`LocalCallError::Unanswered`] if declined.
    pub async fn call<Value, Build>(&self, build: Build) -> Result<Value, LocalCallError>
    where
        Value: Send,
        Build: FnOnce(Reply<Value>) -> Proto::Msg + Send,
    {
        let origin = self.origin()?;
        let (reply, awaited) = correlate();
        self.recipient
            .send_from(origin, build(reply))
            .await
            .map_err(closed)?;
        awaited.answer::<Never>().await.map_err(|call| match call {
            CallError::Refused(never) => match never {},
            CallError::Declined => LocalCallError::Unanswered,
            CallError::Uncertain(never) => match never {},
        })
    }

    /// Deliver the message `build` constructs around an affine [`CallReply`]
    /// that settles as [`LocalCallError::Unanswered`] on drop.
    ///
    /// # Errors
    /// Returns [`LocalCallError::Allocation`], [`LocalCallError::Closed`],
    /// [`LocalCallError::Unread`], or [`LocalCallError::Unanswered`].
    pub async fn call_method<Value, Build>(&self, build: Build) -> Result<Value, LocalCallError>
    where
        Value: Send,
        Build: FnOnce(CallReply<Value>) -> Proto::Msg + Send,
    {
        self.call(|reply| build(CallReply::from(reply))).await?
    }
}

impl<Proto: Protocol<Addr = MailAddr>> Clone for EndpointRef<Proto> {
    fn clone(&self) -> Self {
        Self {
            recipient: self.recipient.clone(),
            allocations: self.allocations.clone(),
        }
    }
}

impl<Proto: Protocol<Addr = MailAddr>> fmt::Debug for EndpointRef<Proto> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EndpointRef")
            .field("protocol", &core::any::type_name::<Proto>())
            .finish_non_exhaustive()
    }
}

impl<Actor: RegisteredActor> ActorRef<Actor> {
    /// Project a flat [`EndpointRef`] for a single or supervised actor, erasing
    /// its internal behavior wrapper stack.
    ///
    /// Returns `None` for pooled or keyed-pool actors, whose workers are
    /// reached exclusively through their pool router.
    #[must_use]
    pub fn endpoint(actor: &Self) -> Option<EndpointRef<ProtocolOf<Actor>>> {
        let local = Self::local(actor);
        let recipient = local.recipient()?;
        Some(EndpointRef::new(recipient, local.allocations().clone()))
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Project a flat [`EndpointRef`] for registered actor `Actor`, erasing its
    /// internal behavior wrapper stack.
    ///
    /// Returns `None` if `Actor` was registered as a worker pool or keyed pool.
    #[must_use]
    pub fn endpoint<Actor, Index>(&self) -> Option<EndpointRef<ProtocolOf<Actor>>>
    where
        Actor: RegisteredActor,
        Actors: HasActor<Actor, Index>,
    {
        let actor = self.actor::<Actor, Index>();
        ActorRef::endpoint(&actor)
    }
}
