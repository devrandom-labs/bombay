use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::{
    AdmissionFailure, EntityDefinition, EntityFamilyAt, EntityRef, EntityRetirementError,
    NativeEntityHost, Passivation, RetirementMode,
};
use crate::local::endpoint::{ActorRef, ExtractLocalEndpoint, SendError, request_actor_shutdown};
use crate::local::ingress::{Admission, AdmissionClosure};
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::{
    ApplicationCallRefusal, ApplicationCallResult, CallError, Reply, correlate,
};
use crate::observe::{Observation, Publisher, pair};
use crate::termination::{ActorRetirementReport, Termination};
use behavior::{
    AllocationRejection, EstablishedRecipient, Ingress, InjectEvent, Never, Protocol, User,
};
use behavior_actors::{Exit, ShutdownRejection, ShutdownRequested};
use communication::{Consumer, ControlSender, Received, TrySendError, mailbox_channel};
use core::fmt;
use core::future::Future;
#[cfg(feature = "remote")]
use core::sync::atomic::AtomicU64;
#[cfg(feature = "remote")]
use futures_util::future::Shared;
use std::sync::{Arc, Weak};
#[cfg(feature = "remote")]
use tokio::sync::oneshot;

impl<P, Event, Families> fmt::Debug for ApplicationHandle<P, Event, Families>
where
    P: Protocol,
    P::Addr: fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApplicationHandle")
            .field("root", &self.root)
            .field("families_type", &core::any::type_name::<Families>())
            .finish_non_exhaustive()
    }
}

impl<P: Protocol, Event, Families: Clone> Clone for ApplicationHandle<P, Event, Families> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            shutdown_control: self.shutdown_control.clone(),
            retirement: self.retirement.clone(),
            allocations: self.allocations.clone(),
            client_capacity: self.client_capacity,
            families: self.families.clone(),
            #[cfg(feature = "remote")]
            cleanup: self.cleanup.clone(),
        }
    }
}

impl<P: Protocol, Event, Families> ApplicationHandle<P, Event, Families> {
    pub(crate) fn new(
        root: ActorRef<P>,
        shutdown_control: Weak<ControlSender<Event>>,
        retirement: Observation<ActorRetirementReport>,
        allocations: ApplicationAddresses,
        client_capacity: MailboxCapacity,
        families: Families,
        #[cfg(feature = "remote")] cleanup: Option<Shared<oneshot::Receiver<()>>>,
    ) -> Self {
        Self {
            root,
            shutdown_control,
            retirement,
            allocations,
            client_capacity,
            families,
            #[cfg(feature = "remote")]
            cleanup,
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) fn cleanup(&self) -> Option<Shared<oneshot::Receiver<()>>> {
        self.cleanup.clone()
    }

    /// Borrow the exact live root's delivery reference.
    #[must_use]
    pub const fn root(&self) -> &ActorRef<P> {
        &self.root
    }

    /// Form a transport-neutral interface from an explicit receptionist product.
    pub fn interface<Api>(&self, api: Api) -> ActorInterface<Api> {
        ActorInterface::new(api, self.allocations.clone(), self.client_capacity)
    }

    /// Establish one affine caller that explicitly selects a target on each send.
    /// Use this when one typed reply mailbox serves multiple capabilities.
    ///
    /// # Errors
    /// Returns the existing allocation rejection without consuming this handle.
    pub fn external<Replies>(&self) -> Result<ExternalActor<Replies>, ExternalActorError>
    where
        Replies: Protocol<Addr = MailAddr>,
        Replies::Msg: Send,
    {
        ExternalActor::establish(&self.allocations, self.client_capacity)
    }

    /// Bind one exact actor recipient or stable Entity reference to a reply client.
    /// The selected target retains its own admission and rejection contract.
    ///
    /// # Errors
    /// Returns the complete original target with its allocation rejection.
    pub fn client_to<Target, Replies>(
        &self,
        target: Target,
    ) -> Result<ApplicationClient<Target, Replies>, ClientTargetError<Target>>
    where
        Target: ExternalTarget,
        Replies: Protocol<Addr = MailAddr>,
        Replies::Msg: Send,
    {
        ApplicationClient::establish(target, &self.allocations, self.client_capacity)
    }

    #[cfg(feature = "remote")]
    pub(crate) fn owned_actor_address<TargetProtocol>(
        &self,
        target: &EstablishedRecipient<TargetProtocol>,
    ) -> Option<MailAddr>
    where
        TargetProtocol: Protocol<Addr = MailAddr>,
    {
        let mut interpreter = ExtractLocalEndpoint;
        let endpoint = target.clone().interpret(&mut interpreter);
        endpoint
            .belongs_to(&self.allocations)
            .then(|| endpoint.address())
    }

    #[cfg(feature = "remote")]
    pub(crate) fn owns_external<Requests>(&self, source: &ExternalActor<Requests>) -> bool
    where
        Requests: Protocol<Addr = MailAddr>,
    {
        self.allocations.downgrade().ptr_eq(&source.application)
    }

    /// Bind one exact actor recipient or stable Entity reference to a one-way sender.
    ///
    /// # Errors
    /// Returns the complete original target with its allocation rejection.
    pub fn sender_to<Target>(
        &self,
        target: Target,
    ) -> Result<ApplicationSender<Target>, ClientTargetError<Target>>
    where
        Target: ExternalTarget,
    {
        ApplicationSender::establish(target, &self.allocations)
    }

    /// Call one exact actor recipient or stable Entity reference and wait for
    /// its correlated answer.
    ///
    /// Polling allocates one fresh caller identity before `build` receives the
    /// attempt's [`Reply`]; dropping the future before its first poll allocates
    /// nothing. The target keeps its own admission and cancellation contract.
    /// See [`Self::call`] for deadlines and termination-aware waits.
    ///
    /// # Errors
    /// Returns [`ApplicationCallRefusal::Allocation`] with the uninvoked builder,
    /// [`ApplicationCallRefusal::Admission`] with the target's native refusal and
    /// complete original command, or [`CallError::Declined`].
    pub fn call_to<'call, Target, Value, Build>(
        &'call self,
        target: &'call Target,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, Target::Error>>
    + Send
    + use<'call, P, Event, Families, Target, Value, Build>
    where
        Target: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> Target::Message + Send,
    {
        call_target(&self.allocations, target, build)
    }

    /// Project lifecycle authority without exposing topology ownership.
    #[must_use]
    pub fn lifecycle(&self) -> ApplicationLifecycle<P, Event> {
        ApplicationLifecycle {
            root: self.root.clone(),
            control: self.shutdown_control.clone(),
            retirement: self.retirement.clone(),
        }
    }

    /// Request shutdown through the existing root lifecycle owner.
    /// Acceptance is a request acknowledgement, not joined retirement.
    /// Missing or ambiguous shutdown authority remains a compile-time denial.
    ///
    /// # Errors
    /// Returns the exact already-stopping or already-stopped rejection.
    pub fn shutdown<ShutdownPath>(&self) -> Result<(), ShutdownRejection>
    where
        Event: InjectEvent<ShutdownRequested, ShutdownPath>,
    {
        self.lifecycle().shutdown()
    }

    /// Observe termination of the exact root through its lifecycle owner.
    /// Complete joined actor custody remains in application cleanup.
    pub fn termination(
        &self,
    ) -> impl Future<Output = Termination<P::Addr>> + use<P, Event, Families> {
        self.lifecycle().termination()
    }

    /// Observe the exact root's joined-retirement assessment through its lifecycle owner.
    /// The report can arrive while application work remains active; complete root
    /// custody and family shutdown remain in the application result.
    /// Cancelling this wait cannot cancel cleanup or another observer.
    pub fn retirement(
        &self,
    ) -> impl Future<Output = ActorRetirementReport> + use<P, Event, Families> {
        self.lifecycle().retirement()
    }

    /// Select one statically declared native Entity family by semantic role.
    #[must_use]
    pub fn entities<Role, Position>(
        &self,
        _: Role,
    ) -> crate::entity::Entities<<Families as EntityFamilyAt<Role, Position>>::Definition>
    where
        Families: EntityFamilyAt<Role, Position>,
    {
        self.families.select_family()
    }

    /// Retire the captured incarnation through its existing processing fence.
    /// Completion is published after the captured incarnation's routing entry is removed.
    /// Independent observers share completion; cancelling a wait does not cancel retirement.
    /// The mode reports graceful fencing or its original forced reason, not error-free cleanup.
    /// Complete native and callback failures remain in the application family result.
    /// Without an acquired completion the wait remains pending, matching other retirement observations.
    ///
    /// # Errors
    /// Returns the exact early refusal without affecting another incarnation.
    #[allow(
        private_bounds,
        reason = "native execution remains a sealed application composition proof"
    )]
    pub async fn retire_entity<Role, Position>(
        &self,
        role: Role,
        id: &<<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Id,
    ) -> Result<RetirementMode, EntityRetirementError>
    where
        Families: EntityFamilyAt<Role, Position>,
        <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Hosts:
            NativeEntityHost<
                <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Behavior,
                <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Terminal,
            >,
{
        self.entities(role).retire_entity(id).await
    }

    /// Begin passivation of one identity in a statically declared family.
    #[must_use]
    #[allow(
        private_bounds,
        reason = "native execution remains a sealed application composition proof"
    )]
    pub fn passivate_entity<Role, Position>(
        &self,
        role: Role,
        id: &<<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Id,
    ) -> Passivation
    where
        Families: EntityFamilyAt<Role, Position>,
        <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Hosts:
            NativeEntityHost<
                <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Behavior,
                <<Families as EntityFamilyAt<Role, Position>>::Definition as EntityDefinition>::Terminal,
            >,
{
        self.entities(role).passivate(id)
    }
}

impl<P, Event, Families> ApplicationHandle<P, Event, Families>
where
    P: Protocol<Addr = MailAddr>,
{
    /// Allocate one root-bound client with sole typed reply receiving.
    /// The reply capability in a domain command can infer `Replies`.
    /// Each call uses the same application allocator and a fresh external identity.
    ///
    /// # Errors
    /// Returns the existing allocation rejection, leaving this handle untouched.
    pub fn client<Replies>(
        &self,
    ) -> Result<ApplicationClient<EstablishedRecipient<P>, Replies>, ExternalActorError>
    where
        Replies: Protocol<Addr = MailAddr>,
        Replies::Msg: Send,
    {
        ApplicationClient::establish(
            self.root.established_recipient(),
            &self.allocations,
            self.client_capacity,
        )
        .map_err(|ClientTargetError { cause, .. }| cause)
    }

    /// Allocate one root-bound sender with no reply or lifecycle authority.
    /// Its real external identity supplies message provenance; no reply protocol
    /// or raw sender address is required from the caller.
    ///
    /// # Errors
    /// Returns the existing allocation rejection, leaving this handle untouched.
    pub fn sender(&self) -> Result<ApplicationSender<EstablishedRecipient<P>>, ExternalActorError> {
        ApplicationSender::establish(self.root.established_recipient(), &self.allocations)
            .map_err(|ClientTargetError { cause, .. }| cause)
    }
}

impl<P, Event, Families> ApplicationHandle<P, Event, Families>
where
    P: Protocol<Addr = MailAddr, Msg: Send + 'static>,
{
    /// Call the exact live root and wait for its correlated answer.
    ///
    /// Polling allocates one fresh caller identity, then `build` receives the
    /// attempt's [`Reply`] and forms the root command. Dropping the future
    /// before its first poll allocates nothing; dropping it after admission
    /// surrenders only reply observation and cannot recall the command or its
    /// effects. No retry, deadline or retargeting is applied.
    ///
    /// The call stays pending while the responder retains or forwards the
    /// token, even after the root terminates with unread input or state still
    /// holding it. A caller selects a deadline with `tokio::time::timeout`, or
    /// ends the wait on the root's observed termination with `select!`. Both
    /// end the wait only: neither proves non-execution, and termination proves
    /// nothing about a delegated reply. The application result still holds
    /// complete unread custody.
    ///
    /// ```
    /// use bombay::prelude::*;
    /// use core::time::Duration;
    ///
    /// enum Command {
    ///     Double { value: u64, reply: Reply<u64> },
    /// }
    ///
    /// struct Doubler;
    ///
    /// #[bombay::actor(sends = { replies: bombay::behavior::InterpreterRequests<ReplyToCaller<u64>> })]
    /// #[allow(clippy::unnecessary_wraps, clippy::unused_self, reason = "the fold returns typed actions")]
    /// impl Doubler {
    ///     fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
    ///         let Command::Double { value, reply } = command;
    ///         Ok(Actions::cont().send_replies(reply.respond(value * 2)))
    ///     }
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let outcome = Application::new(Doubler.stop_on_shutdown())
    ///     .run_with(|application| async move {
    ///         let deadline = tokio::time::timeout(
    ///             Duration::from_secs(5),
    ///             application.call(|reply| Command::Double { value: 4, reply }),
    ///         );
    ///         let doubled = deadline.await.expect("answered before the deadline");
    ///         assert_eq!(doubled.ok(), Some(8));
    ///
    ///         let call = application.call(|reply| Command::Double { value: 5, reply });
    ///         let answer = tokio::select! {
    ///             biased;
    ///             answer = call => answer.ok(),
    ///             _terminated = application.termination() => None,
    ///         };
    ///         assert_eq!(answer, Some(10));
    ///         application.shutdown().expect("shutdown admitted");
    ///     })
    ///     .await;
    /// assert!(outcome.is_ok());
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns [`ApplicationCallRefusal::Allocation`] with the uninvoked builder,
    /// [`ApplicationCallRefusal::Admission`] with the root's native
    /// [`SendError`] and complete original command, or [`CallError::Declined`].
    pub fn call<Value, Build>(
        &self,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, SendError<P::Msg>>>
    + Send
    + use<'_, P, Event, Families, Value, Build>
    where
        Value: Send,
        Build: FnOnce(Reply<Value>) -> P::Msg + Send,
    {
        let allocations = &self.allocations;
        let root = self.root.established_recipient();
        async move { call_target(allocations, &root, build).await }
    }
}

async fn call_target<Target, Value, Build>(
    allocations: &ApplicationAddresses,
    target: &Target,
    build: Build,
) -> ApplicationCallResult<Value, Build, Target::Error>
where
    Target: ExternalTarget,
    Build: FnOnce(Reply<Value>) -> Target::Message,
{
    let origin = match allocations.allocate() {
        Ok(origin) => origin,
        Err(rejection) => {
            return Err(CallError::Refused(ApplicationCallRefusal::Allocation {
                build,
                cause: ExternalActorError::Allocation(rejection),
            }));
        }
    };
    let (reply, awaited) = correlate();
    target
        .send_from(origin, build(reply))
        .await
        .map_err(|refusal| CallError::Refused(ApplicationCallRefusal::Admission(refusal)))?;
    awaited.answer().await
}

/// One affine reply endpoint bound to an explicitly selected typed target.
/// Construction selects the target once. This client grants no lifecycle
/// authority and cannot be cloned to duplicate receiving.
pub struct ApplicationClient<Target, Replies>
where
    Replies: Protocol<Addr = MailAddr>,
{
    target: Target,
    caller: ExternalActor<Replies>,
}

impl<Target, Replies> ApplicationClient<Target, Replies>
where
    Replies: Protocol<Addr = MailAddr>,
    Replies::Msg: Send,
{
    fn establish(
        target: Target,
        allocations: &ApplicationAddresses,
        capacity: MailboxCapacity,
    ) -> Result<Self, ClientTargetError<Target>> {
        match ExternalActor::establish(allocations, capacity) {
            Ok(caller) => Ok(Self { target, caller }),
            Err(cause) => Err(ClientTargetError { target, cause }),
        }
    }

    /// The real allocated sender identity of this client.
    #[must_use]
    pub const fn address(&self) -> MailAddr {
        self.caller.address()
    }

    /// Issue the exact reply capability without duplicating receive authority.
    #[must_use]
    pub fn recipient(&self) -> EstablishedRecipient<Replies> {
        self.caller.recipient()
    }

    /// Admit a command to the selected target using this client's identity.
    /// Admission is distinct from a later business reply.
    ///
    /// # Errors
    /// Returns the selected target's rejection with the complete original command.
    pub fn send(
        &self,
        command: Target::Message,
    ) -> impl Future<Output = Result<(), Target::Error>> + Send + use<'_, Target, Replies>
    where
        Target: ExternalTarget,
    {
        self.caller.send(&self.target, command)
    }

    /// Receive the next typed reply and its actual emitting actor's identity.
    /// Closed admission yields its accepted prefix followed by one terminal
    /// `None`. Stop receiving after `None`; see [`ExternalActor::receive`].
    pub async fn receive(&mut self) -> Option<User<MailAddr, Replies::Msg>> {
        self.caller.receive().await
    }

    /// Close new replies while preserving the accepted prefix for receiving.
    pub fn close_admission(&self) {
        self.caller.close_admission();
    }
}

#[cfg(feature = "remote")]
impl<Target, Replies> ApplicationClient<EstablishedRecipient<Target>, Replies>
where
    Target: Protocol<Addr = MailAddr>,
    Replies: Protocol<Addr = MailAddr>,
    Replies::Msg: Send,
{
    /// Attempt the selected actor's mailbox without waiting for capacity.
    ///
    /// Uses this client's allocated sender identity and exact retained target.
    /// Permission must be checked before each attempt; this performs no
    /// authentication, retry or serialization. Acceptance is distinct from
    /// processing, a business reply and joined retirement.
    ///
    /// # Errors
    /// Returns the native [`TrySendError::Full`] or [`TrySendError::Closed`]
    /// with the complete original command. Closure establishes refused
    /// admission, not completed actor retirement.
    pub fn try_send(&self, command: Target::Msg) -> Result<(), TrySendError<Target::Msg>> {
        self.caller.try_send(&self.target, command)
    }
}

/// One external identity bound to a selected typed target for one-way commands.
/// Owns a fresh address without allocating a reply mailbox. The selected target
/// retains its own admission and lifecycle; dropping this sender does not close it.
pub struct ApplicationSender<Target> {
    target: Target,
    address: MailAddr,
}

impl<Target> ApplicationSender<Target> {
    fn establish(
        target: Target,
        allocations: &ApplicationAddresses,
    ) -> Result<Self, ClientTargetError<Target>> {
        match allocations.allocate() {
            Ok(address) => Ok(Self { target, address }),
            Err(error) => Err(ClientTargetError {
                target,
                cause: ExternalActorError::Allocation(error),
            }),
        }
    }

    /// The real allocated sender identity supplied with each command.
    #[must_use]
    pub const fn address(&self) -> MailAddr {
        self.address
    }

    /// Admit a one-way command to the selected typed target.
    ///
    /// # Errors
    /// Returns the selected target's rejection with the complete original command.
    pub fn send(
        &self,
        command: Target::Message,
    ) -> impl Future<Output = Result<(), Target::Error>> + Send + use<'_, Target>
    where
        Target: ExternalTarget,
    {
        self.target.send_from(self.address, command)
    }
}

impl<P> ApplicationSender<EstablishedRecipient<P>>
where
    P: Protocol<Addr = MailAddr>,
{
    /// Attempt a one-way command without waiting for mailbox capacity.
    ///
    /// Uses this sender's original identity and the exact selected recipient.
    /// Stable Entity resolution uses [`Self::send`] instead.
    ///
    /// # Errors
    /// Returns Full or Closed with the complete original command, preserving
    /// the admission contract of [`ExternalActor::try_send`].
    pub fn try_send(&self, command: P::Msg) -> Result<(), TrySendError<P::Msg>> {
        let mut interpreter = ExtractLocalEndpoint;
        let endpoint = self.target.clone().interpret(&mut interpreter);
        endpoint.try_send_from(self.address, command)
    }
}

impl<P, Event> fmt::Debug for ApplicationLifecycle<P, Event>
where
    P: Protocol,
    P::Addr: fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApplicationLifecycle")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl<P: Protocol, Event> Clone for ApplicationLifecycle<P, Event> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            control: self.control.clone(),
            retirement: self.retirement.clone(),
        }
    }
}

impl<P: Protocol, Event> ApplicationLifecycle<P, Event> {
    /// Request shutdown through the root lifecycle lane.
    /// The unique typed ingress path is inferred through actor layers.
    /// An absent or ambiguous shutdown lane cannot be inferred.
    ///
    /// # Errors
    ///
    /// Returns the exact rejection when the root is already stopping or has
    /// already stopped.
    pub fn shutdown<ShutdownPath>(&self) -> Result<(), ShutdownRejection>
    where
        Event: InjectEvent<ShutdownRequested, ShutdownPath>,
    {
        if self.root.termination_observation().try_get().is_some() {
            return Err(ShutdownRejection::AlreadyStopped);
        }
        let Some(control) = self.control.upgrade() else {
            return Err(self.root.shutdown_rejection());
        };
        request_actor_shutdown(
            &self.root,
            &control,
            Ingress::<ShutdownRequested, ShutdownPath>::new(),
        )
    }

    /// Observe the exact root's joined-retirement assessment.
    ///
    /// The report is available while application work is still running; it
    /// does not wait for final native-result handoff or Entity family shutdown.
    /// Independent observers share the fact, and cancelling a borrowed wait
    /// cannot cancel cleanup or another observer.
    pub fn retirement(&self) -> impl Future<Output = ActorRetirementReport> + use<P, Event> {
        let retirement = self.retirement.clone();
        async move { retirement.await }
    }

    /// Observe termination of the exact root incarnation.
    pub fn termination(&self) -> impl Future<Output = Termination<P::Addr>> + use<P, Event> {
        self.root.termination()
    }
}

/// One statically typed destination accepted by [`ExternalActor::send`].
///
/// Bombay implements this sealed contract for exact actor recipients and
/// stable Entity references. Applications select a capability value; they do
/// not implement routing or inspect addresses.
pub trait ExternalTarget: target_sealed::Sealed {
    /// Message admitted by this capability.
    type Message: Send + 'static;
    /// Exact rejection returned by this capability.
    type Error;

    #[doc(hidden)]
    fn send_from(
        &self,
        origin: MailAddr,
        message: Self::Message,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

impl<Target> target_sealed::Sealed for EstablishedRecipient<Target> where
    Target: Protocol<Addr = MailAddr>
{
}

impl<Target> ExternalTarget for EstablishedRecipient<Target>
where
    Target: Protocol<Addr = MailAddr>,
    Target::Msg: Send + 'static,
{
    type Message = Target::Msg;
    type Error = SendError<Target::Msg>;

    fn send_from(
        &self,
        origin: MailAddr,
        message: Self::Message,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let mut interpreter = ExtractLocalEndpoint;
        let endpoint = self.clone().interpret(&mut interpreter);
        async move { endpoint.send_from(origin, message).await }
    }
}

impl<D> target_sealed::Sealed for EntityRef<D> where D: EntityDefinition {}

impl<D> ExternalTarget for EntityRef<D>
where
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
{
    type Message = behavior::BehaviorMessage<D::Behavior>;
    type Error = AdmissionFailure<Self::Message>;

    fn send_from(
        &self,
        origin: MailAddr,
        message: Self::Message,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.admit_from(origin, message)
    }
}

impl<Api> fmt::Debug for ActorInterface<Api> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActorInterface")
            .field("api_type", &core::any::type_name::<Api>())
            .finish_non_exhaustive()
    }
}

impl<Api> Clone for ActorInterface<Api>
where
    Api: Clone,
{
    fn clone(&self) -> Self {
        Self {
            api: self.api.clone(),
            allocations: self.allocations.clone(),
            client_capacity: self.client_capacity,
        }
    }
}

impl<Api> ActorInterface<Api> {
    pub(crate) const fn new(
        api: Api,
        allocations: ApplicationAddresses,
        client_capacity: MailboxCapacity,
    ) -> Self {
        Self {
            api,
            allocations,
            client_capacity,
        }
    }

    /// Borrow the statically declared receptionist product.
    #[must_use]
    pub const fn api(&self) -> &Api {
        &self.api
    }

    /// Bind one explicitly exported target to an affine reply client.
    /// This grants no application lifecycle authority.
    ///
    /// # Errors
    /// Returns the complete original target with its allocation rejection.
    pub fn client_to<Target, Replies>(
        &self,
        target: Target,
    ) -> Result<ApplicationClient<Target, Replies>, ClientTargetError<Target>>
    where
        Target: ExternalTarget,
        Replies: Protocol<Addr = MailAddr>,
        Replies::Msg: Send,
    {
        ApplicationClient::establish(target, &self.allocations, self.client_capacity)
    }

    /// Bind one explicitly exported target to a real one-way sender.
    ///
    /// # Errors
    /// Returns the complete original target with its allocation rejection.
    pub fn sender_to<Target>(
        &self,
        target: Target,
    ) -> Result<ApplicationSender<Target>, ClientTargetError<Target>>
    where
        Target: ExternalTarget,
    {
        ApplicationSender::establish(target, &self.allocations)
    }

    /// Establish one real external actor for a concrete reply protocol.
    ///
    /// The returned actor owns one fresh allocated address, one exact cloneable
    /// recipient, and the only receive authority for its mailbox.
    ///
    /// # Errors
    ///
    /// Returns the exact allocation failure. No raw address or unbound
    /// recipient is returned on failure.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(&self.allocations, self.client_capacity)
    }
}

impl<P> fmt::Debug for ExternalActor<P>
where
    P: Protocol<Addr = MailAddr>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExternalActor")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl<P> ExternalActor<P>
where
    P: Protocol<Addr = MailAddr>,
    P::Msg: Send,
{
    pub(crate) fn establish(
        allocations: &ApplicationAddresses,
        capacity: MailboxCapacity,
    ) -> Result<Self, ExternalActorError> {
        let address = allocations
            .allocate()
            .map_err(ExternalActorError::Allocation)?;
        let (control_liveness, owner, mailbox, receiver) =
            mailbox_channel::<Never, User<MailAddr, P::Msg>>(communication::Config::new(
                capacity.get(),
            ));
        let admission = Arc::new(Admission::new(owner));
        let (termination, observation) = pair();
        let endpoint =
            ActorRef::external(address, mailbox, Arc::downgrade(&admission), observation);
        let recipient = endpoint.established_recipient();
        Ok(Self {
            address,
            #[cfg(feature = "remote")]
            application: allocations.downgrade(),
            recipient,
            admission,
            _control_liveness: control_liveness,
            receiver,
            termination: Some(termination),
        })
    }

    /// The fresh logical identity supplied as `User::from` by [`Self::send`].
    #[must_use]
    pub const fn address(&self) -> MailAddr {
        self.address
    }

    /// Clone the exact reply capability without duplicating receive authority.
    #[must_use]
    pub fn recipient(&self) -> EstablishedRecipient<P> {
        self.recipient.clone()
    }

    /// Send directly to one exact exported or extruded actor capability.
    ///
    /// The external actor's own allocated address is always used as the message
    /// origin. The reply destination remains an explicit field of the domain
    /// message when the protocol requires one.
    ///
    /// # Errors
    ///
    /// Returns the exact rejected message when the destination incarnation is
    /// no longer accepting user messages.
    pub fn send<'a, Target>(
        &'a self,
        target: &'a Target,
        message: Target::Message,
    ) -> impl Future<Output = Result<(), Target::Error>> + Send + use<'a, P, Target>
    where
        Target: ExternalTarget,
    {
        target.send_from(self.address, message)
    }

    /// Attempt delivery to an exact actor without waiting for mailbox capacity.
    ///
    /// Uses this external actor's allocated address as `User::from`. The
    /// recipient never resolves or retargets to a replacement. This operation
    /// performs no remote authentication; a caller enforcing permission must
    /// recheck it before each attempt. Existing mailbox synchronization remains.
    /// Stable Entity resolution and hydration use [`Self::send`] instead.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] or [`TrySendError::Closed`] with the exact
    /// original message. Closure establishes refused admission, not actor
    /// termination or joined retirement. Error Debug can reveal the payload;
    /// non-Debug messages remain supported through exhaustive matching.
    pub fn try_send<Target>(
        &self,
        target: &EstablishedRecipient<Target>,
        message: Target::Msg,
    ) -> Result<(), TrySendError<Target::Msg>>
    where
        Target: Protocol<Addr = MailAddr>,
    {
        let mut interpreter = ExtractLocalEndpoint;
        let endpoint = target.clone().interpret(&mut interpreter);
        endpoint.try_send_from(self.address, message)
    }

    /// Receive the next message and its truthful actor origin.
    ///
    /// Returns `None` after admission closes and every accepted message has
    /// been yielded. This end marker is delivered once: stop receiving after
    /// `None`. Receiving again can wait while the control lane remains open.
    pub async fn receive(&mut self) -> Option<User<MailAddr, P::Msg>> {
        match self.receiver.recv().await? {
            Received::User(message) => Some(message),
            Received::UserLaneClosed => None,
            Received::Control(never) => match never {},
        }
    }

    /// Close new reply admission while retaining the already accepted prefix.
    pub fn close_admission(&self) {
        match self.admission.close() {
            AdmissionClosure::Closed | AdmissionClosure::AlreadyClosed => {}
        }
    }
}

impl<P> Drop for ExternalActor<P>
where
    P: Protocol<Addr = MailAddr>,
{
    fn drop(&mut self) {
        match self.admission.close() {
            AdmissionClosure::Closed | AdmissionClosure::AlreadyClosed => {}
        }
        if let Some(termination) = self.termination.take() {
            termination.complete(Ok(Exit::Normal));
        }
    }
}

mod target_sealed {
    pub trait Sealed {}
}

/// A live application's typed root and capability projections.
pub struct ApplicationHandle<P: Protocol, Event, Families = ()> {
    root: ActorRef<P>,
    shutdown_control: Weak<ControlSender<Event>>,
    retirement: Observation<ActorRetirementReport>,
    allocations: ApplicationAddresses,
    client_capacity: MailboxCapacity,
    families: Families,
    #[cfg(feature = "remote")]
    cleanup: Option<Shared<oneshot::Receiver<()>>>,
}

/// Explicit application lifecycle authority, separate from actor messaging.
pub struct ApplicationLifecycle<P: Protocol, Event> {
    root: ActorRef<P>,
    control: Weak<ControlSender<Event>>,
    retirement: Observation<ActorRetirementReport>,
}

/// A transport-neutral product of explicitly exported actor capabilities.
///
/// `Api` is application-defined. Bombay neither infers exports from topology
/// nor grants lifecycle authority through this value.
pub struct ActorInterface<Api> {
    api: Api,
    allocations: ApplicationAddresses,
    client_capacity: MailboxCapacity,
}

/// Exact failure to establish an external actor endpoint.
#[derive(Debug, thiserror::Error)]
pub enum ExternalActorError {
    /// Bombay's one never-wrapping application address source is exhausted.
    #[error("the Bombay application has exhausted its local address space")]
    Allocation(#[source] AllocationRejection),
}

/// Failure to bind an explicitly selected target to an external endpoint.
///
/// Returns the complete original target beside the exact allocation cause.
/// `Debug` omits the target, so the target needs no `Debug` bound.
#[derive(thiserror::Error)]
#[error("binding the selected target to an external endpoint failed")]
pub struct ClientTargetError<Target> {
    pub target: Target,
    #[source]
    pub cause: ExternalActorError,
}

impl<Target> fmt::Debug for ClientTargetError<Target> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientTargetError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

/// One allocated external actor with affine receive authority.
///
/// This value intentionally does not implement `Clone`. Cloneable producer
/// authority is available separately through [`Self::recipient`].
pub struct ExternalActor<P>
where
    P: Protocol<Addr = MailAddr>,
{
    address: MailAddr,
    #[cfg(feature = "remote")]
    application: Weak<AtomicU64>,
    recipient: EstablishedRecipient<P>,
    admission: Arc<Admission<User<MailAddr, P::Msg>>>,
    _control_liveness: ControlSender<Never>,
    receiver: Consumer<Never, User<MailAddr, P::Msg>>,
    termination: Option<Publisher<Termination<MailAddr>>>,
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../tests/interface_whitebox/mod.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "../tests/interface_whitebox/endpoints.rs"]
mod installed_shutdown_contract;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../tests/interface_whitebox/calls.rs"]
mod correlated_calls;
