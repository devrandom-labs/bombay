//! One concrete task-launch boundary for local actors.

use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::Weak;
use std::task::Poll;

use crate::address::MailAddr;
use crate::local::observation::TerminationObservations;
use crate::local::settlement::ActionSettlementOf;
use crate::local::timers::LocalTimers;
use crate::observe;
use crate::terminal::{
    ActorNotificationReceipts, ActorRetirementReport, LocalOutcome, RetirementNotificationError,
    UnreadMail, publish_retirement_report,
};
use crate::{ActorExecutionOutcome, Retirement};
use behavior::{
    Behavior, BehaviorMessage, BehaviorSettlements, BirthMode, ClassifySettlement, Never, Protocol,
    User,
};
use bombay_engine::Driver;
use bombay_engine::{Completion, DriverError};
use communication::Config;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};

use super::ActorExecution;
use super::termination::TerminationPublication;
use crate::local::environment::{LocalEnvironment, LocalResidual, PrivateCommitment};
use crate::local::execution::{LocalRetirementRequest, OwnerCancellation};
use crate::local::ingress::{EntityIngress, IngressMode, StandardIngress};
use crate::local::reports::LocalTerminalReports;
use crate::local::settlement::CommitActions;
use crate::local::{ActorRef, LocalActivationRejection};

#[path = "launch/error.rs"]
mod error;

pub use error::LaunchPhase;
pub(crate) use error::{LaunchRefusal, SpawnError};

pub(crate) struct OwnedActor<B, Descendants>
where
    B: BehaviorSettlements,
{
    pub(crate) actor: ActorRef<B::Protocol>,
    pub(crate) control: communication::ControlSender<B::Event>,
    pub(crate) task: OwnedTask<B, Descendants>,
    pub(crate) binding: Option<oneshot::Sender<()>>,
}

impl<B, Descendants> OwnedActor<B, Descendants>
where
    B: BehaviorSettlements,
{
    #[cfg(feature = "durable")]
    pub(crate) fn with_retirement_observation(
        mut self,
        publication: Option<observe::Publisher<()>>,
    ) -> Self {
        self.task.cancellation.observation = publication;
        self
    }

    #[cfg_attr(
        not(any(feature = "durable", test)),
        expect(
            dead_code,
            reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
        )
    )]
    pub(crate) fn acknowledge_binding(&mut self) {
        if let Some(binding) = self.binding.take() {
            let acknowledgement = binding.send(());
            assert!(
                acknowledgement.is_ok(),
                "the privately committed actor awaits its owning binding"
            );
        }
    }
}

pub(crate) struct OwnedTask<B, Descendants>
where
    B: BehaviorSettlements,
{
    task: Option<JoinHandle<LocalOutcome<B, Descendants>>>,
    termination_notification: oneshot::Receiver<Result<(), RetirementNotificationError>>,
    cancellation: OwnerCancellationAuthority,
}

/// Requests actor cleanup if its startup or join waiter disappears.
pub(crate) struct OwnerCancellationAuthority {
    sender: Option<oneshot::Sender<OwnerCancellation>>,
    #[cfg(feature = "durable")]
    observation: Option<observe::Publisher<()>>,
}

impl OwnerCancellationAuthority {
    fn new(sender: oneshot::Sender<OwnerCancellation>) -> Self {
        Self {
            sender: Some(sender),
            #[cfg(feature = "durable")]
            observation: None,
        }
    }

    fn request(&mut self) {
        if let Some(sender) = self.sender.take() {
            match sender.send(OwnerCancellation) {
                Ok(()) | Err(OwnerCancellation) => {}
            }
            #[cfg(feature = "durable")]
            if let Some(observation) = self.observation.take() {
                observation.complete(());
            }
        }
    }

    fn disarm(&mut self) {
        drop(self.sender.take());
    }

    async fn finish<T>(mut self, task: JoinHandle<T>) -> Result<T, JoinError> {
        let joined = task.await;
        self.disarm();
        joined
    }
}

impl Drop for OwnerCancellationAuthority {
    fn drop(&mut self) {
        self.request();
    }
}

/// The joined actor, its outcome disposal, its two notification results and
/// the messages its mailbox held unread.
pub(crate) struct ReportedJoin {
    /// The disposal task's join around the original actor task's join.
    pub(crate) joined: Result<Result<(), JoinError>, JoinError>,
    pub(crate) notifications: Result<ActorNotificationReceipts, oneshot::error::RecvError>,
    pub(crate) unread: Result<UnreadMail, oneshot::error::RecvError>,
}

/// Settles the user messages an actor's mailbox held unread at retirement,
/// outside every transition, before they are kept as evidence.
pub(crate) type SettleUnread<B> =
    Box<dyn FnOnce(&mut Vec<User<MailAddr, BehaviorMessage<B>>>) + Send>;

/// Keep every unread message untouched.
pub(crate) const fn keep_unread<Message>(_unread: &mut Vec<User<MailAddr, Message>>) {}

/// Dispose every unread message of a retired child actor once its termination
/// notification and retirement report have been published.
///
/// Child tasks never surface `UnreadMail` to callers; dropping unread messages
/// here wakes waiting correlated callers immediately while draining every
/// remaining item and preserving the first destructor panic as the child task's
/// join error.
pub(crate) fn dispose_unread<Message>(unread: &mut Vec<User<MailAddr, Message>>) {
    let mut first_panic = None;
    for message in unread.drain(..) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(message)))
            && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    if let Some(panic) = first_panic {
        resume_unwind(panic);
    }
}

/// One established actor's join, report publication and outcome disposal.
pub(crate) struct ReportedTask<B>
where
    B: Behavior,
{
    task: Option<JoinHandle<Result<(), JoinError>>>,
    notifications: oneshot::Receiver<ActorNotificationReceipts>,
    unread: oneshot::Receiver<UnreadMail>,
    cancellation: OwnerCancellationAuthority,
    behavior: core::marker::PhantomData<fn() -> B>,
}

/// One published application-registered actor with its shutdown lane and join.
pub(crate) struct RootActor<B, Descendants>
where
    B: BehaviorSettlements,
{
    pub(crate) actor: ActorRef<B::Protocol>,
    pub(crate) shutdown_control: Weak<communication::ControlSender<B::Event>>,
    pub(crate) task: OwnedTask<B, Descendants>,
}

impl<B, Descendants> OwnedTask<B, Descendants>
where
    B: BehaviorSettlements,
    B::Event: Send + 'static,
{
    pub(crate) fn request_retirement(&mut self) {
        self.cancellation.request();
    }

    /// Acquire this exact actor result in the caller's destination before
    /// disposing the join operation. Empty or coexisting slots stay unchanged.
    pub(crate) async fn receive_finish(
        owned: &mut Option<Self>,
        received: &mut Option<Result<LocalOutcome<B, Descendants>, JoinError>>,
        termination_notification: &mut Option<Result<(), RetirementNotificationError>>,
    ) {
        if received.is_some() && termination_notification.is_some() {
            return;
        }
        poll_fn(|context| {
            let Some(actor_task) = owned.as_mut() else {
                return Poll::Ready(());
            };
            if let Some(task) = actor_task.task.as_mut() {
                if received.is_some() || termination_notification.is_some() {
                    return Poll::Ready(());
                }
                match Pin::new(task).poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(joined) => {
                        *received = Some(joined);
                        drop(actor_task.task.take());
                        actor_task.cancellation.disarm();
                    }
                }
            }
            if termination_notification.is_none() {
                match Pin::new(&mut actor_task.termination_notification).poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(notification) => {
                        *termination_notification = Some(notification.unwrap_or_else(|error| {
                            Err(RetirementNotificationError::ReceiptClosed { error })
                        }));
                    }
                }
            }
            // Both original facts are outside before their owning operation is disposed.
            drop(owned.take());
            Poll::Ready(())
        })
        .await;
    }

    pub(crate) async fn receive_retirement(
        owned: &mut Option<Self>,
        received: &mut Option<Result<LocalOutcome<B, Descendants>, JoinError>>,
        termination_notification: &mut Option<Result<(), RetirementNotificationError>>,
    ) {
        if let Some(actor_task) = owned.as_mut()
            && actor_task.task.is_some()
        {
            if received.is_some() || termination_notification.is_some() {
                return;
            }
            actor_task.cancellation.request();
        }
        Self::receive_finish(owned, received, termination_notification).await;
    }

    #[cfg_attr(
        not(any(feature = "durable", test)),
        expect(
            dead_code,
            reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
        )
    )]
    pub(crate) async fn retire(
        self,
    ) -> (
        Result<LocalOutcome<B, Descendants>, JoinError>,
        Result<(), RetirementNotificationError>,
    ) {
        let mut owned = Some(self);
        let mut received = None;
        let mut termination_notification = None;
        Self::receive_retirement(&mut owned, &mut received, &mut termination_notification).await;
        (
            received.expect("the original actor retirement result was acquired"),
            termination_notification.expect("the original termination notification was acquired"),
        )
    }
}

type OutcomeResidual<B, Descendants> =
    LocalResidual<B, User<behavior::BehaviorAddr<B>, BehaviorMessage<B>>, Descendants>;

/// The retained residual of an outcome that kept one.
const fn residual_mut<B, Descendants>(
    outcome: &mut LocalOutcome<B, Descendants>,
) -> Option<&mut OutcomeResidual<B, Descendants>>
where
    B: BehaviorSettlements,
{
    match outcome {
        ActorExecutionOutcome::Completed { residual, .. }
        | ActorExecutionOutcome::BehaviorFailed { residual, .. }
        | ActorExecutionOutcome::InitializationPanicked { residual, .. }
        | ActorExecutionOutcome::ActivationFailed { residual, .. }
        | ActorExecutionOutcome::SettlementFailed { residual, .. }
        | ActorExecutionOutcome::TransitionPanicked { residual, .. }
        | ActorExecutionOutcome::HostExecutionPanicked { residual, .. }
        | ActorExecutionOutcome::ActivationPanicked { residual, .. }
        | ActorExecutionOutcome::RetirementPanicked { residual, .. }
        | ActorExecutionOutcome::InterpreterContractFailed { residual, .. } => Some(residual),
        ActorExecutionOutcome::Panicked | ActorExecutionOutcome::Cancelled => None,
    }
}

async fn settle_local_outcome<B, Descendants>(
    mut outcome: LocalOutcome<B, Descendants>,
) -> LocalOutcome<B, Descendants>
where
    B: BehaviorSettlements,
    B::Event: Send + 'static,
{
    let residual = residual_mut(&mut outcome);
    if let Some(residual) = residual {
        residual.receive_activation_tasks().await;
    }
    outcome
}

async fn startup_failure<B, Descendants>(
    task: JoinHandle<LocalOutcome<B, Descendants>>,
    cancellation: OwnerCancellationAuthority,
    termination_notification: oneshot::Receiver<Result<(), RetirementNotificationError>>,
) -> SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    B::Event: Send + 'static,
{
    let joined = cancellation.finish(task).await;
    let termination_notification = termination_notification
        .await
        .unwrap_or_else(|error| Err(RetirementNotificationError::ReceiptClosed { error }));
    let retirement_report = ActorRetirementReport::from_joined(&joined, &termination_notification);
    match joined {
        Ok(outcome) => SpawnError::from_local(outcome, termination_notification, retirement_report),
        Err(error) => SpawnError::ActorTaskFailed {
            error,
            termination_notification,
            retirement_report,
        },
    }
}

impl<B> ReportedTask<B>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    B::Event: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    <B::Birth as BirthMode>::Child: Send,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    ActionSettlementOf<B>: Send + 'static,
{
    /// Publish the joined report, settle the unread mailbox with `settle`,
    /// then dispose the native outcome on this task so a panicking user
    /// destructor surfaces as its join error.
    pub(crate) fn report(
        task: OwnedTask<B, ()>,
        retirement_publisher: observe::Publisher<ActorRetirementReport>,
        settle: SettleUnread<B>,
    ) -> Self {
        let OwnedTask {
            task: actor_task,
            termination_notification,
            cancellation,
        } = task;
        let actor_task = actor_task.expect("a newly bound child owns its original actor join");
        let (notification_publication, notification_receipt) = oneshot::channel();
        let (unread_publication, unread_receipt) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut joined = actor_task.await;
            let notification = termination_notification
                .await
                .unwrap_or_else(|error| Err(RetirementNotificationError::ReceiptClosed { error }));
            let retirement_report = ActorRetirementReport::from_joined(&joined, &notification);
            let retirement = publish_retirement_report(retirement_publisher, retirement_report);
            let mut unread = joined
                .as_mut()
                .ok()
                .and_then(residual_mut)
                .map(LocalResidual::take_unread)
                .unwrap_or_default();
            let count = unread.len();
            // Settlement publishes answers to waiting callers; a caller's
            // panicking waker surfaces as this task's join error, after the
            // evidence is transferred and the outcome disposed.
            let settled = catch_unwind(AssertUnwindSafe(|| settle(&mut unread)));
            let refused_unread = unread_publication
                .send(UnreadMail::new(count, unread))
                .err();
            let notifications = ActorNotificationReceipts {
                termination: notification,
                retirement,
            };
            let refused_notifications = notification_publication.send(notifications).err();
            let disposed = joined.map(drop);
            drop(refused_notifications);
            drop(refused_unread);
            if let Err(panic) = settled {
                resume_unwind(panic);
            }
            disposed
        });
        Self {
            task: Some(task),
            notifications: notification_receipt,
            unread: unread_receipt,
            cancellation,
            behavior: core::marker::PhantomData,
        }
    }
}

impl<B> ReportedTask<B>
where
    B: Behavior,
{
    pub(crate) fn request_retirement(&mut self) {
        self.cancellation.request();
    }

    /// Request the exact reported child's retirement and acquire the whole
    /// actor/disposal result before the borrowing join producer is disposed.
    pub(crate) async fn receive_retirement(
        owned: &mut Option<Self>,
        received: &mut Option<Result<Result<(), JoinError>, JoinError>>,
        notifications: &mut Option<Result<ActorNotificationReceipts, oneshot::error::RecvError>>,
    ) {
        if received.is_some() && notifications.is_some() {
            return;
        }
        if let Some(projection_task) = owned.as_mut()
            && projection_task.task.is_some()
        {
            if received.is_some() || notifications.is_some() {
                return;
            }
            projection_task.cancellation.request();
        }
        poll_fn(|context| {
            let Some(projection_task) = owned.as_mut() else {
                return Poll::Ready(());
            };
            if let Some(task) = projection_task.task.as_mut() {
                if received.is_some() || notifications.is_some() {
                    return Poll::Ready(());
                }
                match Pin::new(task).poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(joined) => {
                        *received = Some(joined);
                        drop(projection_task.task.take());
                        projection_task.cancellation.disarm();
                    }
                }
            }
            if notifications.is_none() {
                match Pin::new(&mut projection_task.notifications).poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(notification) => {
                        *notifications = Some(notification);
                    }
                }
            }
            drop(owned.take());
            Poll::Ready(())
        })
        .await;
    }

    /// Await the reported actor without requesting its cancellation.
    pub(crate) async fn join(self) -> ReportedJoin {
        let Self {
            task,
            notifications,
            unread,
            cancellation,
            behavior: _,
        } = self;
        let task = task.expect("the unobserved reported actor owns its original join");
        let joined = cancellation.finish(task).await;
        let notifications = notifications.await;
        let unread = unread.await;
        ReportedJoin {
            joined,
            notifications,
            unread,
        }
    }
}

/// The exact Address-owned endpoint table for one concrete Behavior protocol.
#[doc(hidden)]
pub use crate::local::endpoint::ActorSpace;

/// One spawned owned actor whose private binding commitment is still pending.
pub(crate) struct StartingActor<B, Retired>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    pub(crate) startup: oneshot::Receiver<PrivateCommitment<B::Protocol>>,
    pub(crate) control: communication::ControlSender<B::Event>,
    pub(crate) task: OwnedTask<B, Retired>,
}

pub(crate) fn spawn_owned_execution<B, I>(
    addresses: ActorSpace<B::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: B,
    make_interpreter: impl FnOnce(
        communication::ControlSender<B::Event>,
        LocalTerminalReports,
        LocalTimers<B::Event>,
        TerminationObservations<MailAddr, B::Event>,
    ) -> I,
) -> StartingActor<B, I::Retired>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    B::Event: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    I: CommitActions<B> + Send + 'static,
    crate::local::settlement::ActionSettlementOf<B>: ClassifySettlement + Send,
    I::Retired: Send + 'static,
{
    let LocalExecution {
        cancellation,
        startup,
        control,
        task,
        termination_notification,
    } = spawn_local_execution::<B, I, StandardIngress, _, _, _>(
        addresses,
        config,
        address,
        behavior,
        make_interpreter,
        |environment| {
            let (commitment, committed) = oneshot::channel();
            let control = environment.control();
            (
                environment.with_private_commitment(commitment),
                committed,
                control,
            )
        },
    );
    StartingActor {
        startup,
        control,
        task: OwnedTask {
            task: Some(task),
            termination_notification,
            cancellation,
        },
    }
}

#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
#[cfg_attr(
    not(any(feature = "durable", test)),
    expect(
        dead_code,
        reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
    )
)]
pub(crate) async fn spawn_owned_entity_with<B, I>(
    addresses: ActorSpace<B::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: B,
    make_interpreter: impl FnOnce(
        communication::ControlSender<B::Event>,
        LocalTerminalReports,
        LocalTimers<B::Event>,
        TerminationObservations<MailAddr, B::Event>,
    ) -> I,
) -> Result<OwnedActor<B, I::Retired>, SpawnError<B, I::Retired>>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    B::Event: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    I: CommitActions<B> + Send + 'static,
    crate::local::settlement::ActionSettlementOf<B>: ClassifySettlement + Send,
    I::Retired: Send + 'static,
{
    spawn_owned_with_mode::<B, I, EntityIngress>(
        addresses,
        config,
        address,
        behavior,
        make_interpreter,
    )
    .await
}

#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
#[cfg_attr(
    not(any(feature = "durable", test)),
    expect(
        dead_code,
        reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
    )
)]
async fn spawn_owned_with_mode<Actor, Interpreter, Ingress>(
    addresses: ActorSpace<Actor::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: Actor,
    make_interpreter: impl FnOnce(
        communication::ControlSender<Actor::Event>,
        LocalTerminalReports,
        LocalTimers<Actor::Event>,
        TerminationObservations<MailAddr, Actor::Event>,
    ) -> Interpreter,
) -> Result<OwnedActor<Actor, Interpreter::Retired>, SpawnError<Actor, Interpreter::Retired>>
where
    Actor: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    Ingress: IngressMode<Actor, Retired = User<MailAddr, BehaviorMessage<Actor>>> + 'static,
    Actor::Event: Send + 'static,
    BehaviorMessage<Actor>: Send + 'static,
    Actor::Sends: Send + 'static,
    Actor::Error: Send + 'static,
    Actor::InterpretationCustody: Send + 'static,
    Actor::SourceCustody: Send + 'static,
    <Actor::Birth as BirthMode>::Child: Send + 'static,
    Interpreter: CommitActions<Actor> + Send + 'static,
    ActionSettlementOf<Actor>: ClassifySettlement + Send,
    Interpreter::Retired: Send + 'static,
{
    let (PrivateCommitment { actor, acknowledge }, control, task) =
        spawn_local_with::<Actor, Interpreter, Ingress, _, _, _>(
            addresses,
            config,
            address,
            behavior,
            make_interpreter,
            |environment| {
                let (commitment, committed) = oneshot::channel();
                let control = environment.control();
                let environment = environment.with_private_commitment(commitment);
                (environment, committed, control)
            },
        )
        .await?;
    Ok(OwnedActor {
        actor,
        control,
        task,
        binding: Some(acknowledge),
    })
}

/// Launch one application-registered actor and await its published endpoint.
#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
pub(crate) async fn spawn_registered_with<B, I>(
    addresses: ActorSpace<B::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: B,
    make_interpreter: impl FnOnce(
        communication::ControlSender<B::Event>,
        LocalTerminalReports,
        LocalTimers<B::Event>,
        TerminationObservations<MailAddr, B::Event>,
    ) -> I,
) -> Result<RootActor<B, I::Retired>, SpawnError<B, I::Retired>>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    B::Event: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    I: CommitActions<B> + Send + 'static,
    ActionSettlementOf<B>: ClassifySettlement + Send,
    I::Retired: Send + 'static,
{
    let (actor, shutdown_control, task) = spawn_local_with::<B, I, StandardIngress, _, _, _>(
        addresses,
        config,
        address,
        behavior,
        make_interpreter,
        |environment| {
            let (publication, activation) = oneshot::channel();
            let shutdown_control = environment.shutdown_control();
            let environment = environment.publish_with(move |actor| {
                drop(publication.send(actor));
            });
            (environment, activation, shutdown_control)
        },
    )
    .await?;
    Ok(RootActor {
        actor,
        shutdown_control,
        task,
    })
}

#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
async fn spawn_local_with<Actor, Interpreter, Ingress, Publication, Start, Control>(
    addresses: ActorSpace<Actor::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: Actor,
    make_interpreter: impl FnOnce(
        communication::ControlSender<Actor::Event>,
        LocalTerminalReports,
        LocalTimers<Actor::Event>,
        TerminationObservations<MailAddr, Actor::Event>,
    ) -> Interpreter,
    publish: impl FnOnce(
        LocalEnvironment<Actor, Interpreter, Ingress>,
    ) -> (
        LocalEnvironment<Actor, Interpreter, Ingress, Publication>,
        oneshot::Receiver<Start>,
        Control,
    ),
) -> Result<
    (Start, Control, OwnedTask<Actor, Interpreter::Retired>),
    SpawnError<Actor, Interpreter::Retired>,
>
where
    Actor: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    Ingress: IngressMode<Actor, Retired = User<MailAddr, BehaviorMessage<Actor>>> + 'static,
    Publication: FnOnce(ActorRef<Actor::Protocol>) + Send + 'static,
    Actor::Event: Send + 'static,
    BehaviorMessage<Actor>: Send + 'static,
    Actor::Sends: Send + 'static,
    Actor::Error: Send + 'static,
    Actor::InterpretationCustody: Send + 'static,
    Actor::SourceCustody: Send + 'static,
    <Actor::Birth as BirthMode>::Child: Send + 'static,
    Interpreter: CommitActions<Actor> + Send + 'static,
    ActionSettlementOf<Actor>: ClassifySettlement + Send,
    Interpreter::Retired: Send + 'static,
    Start: Send,
    Control: Send,
{
    let LocalExecution {
        cancellation,
        startup,
        control,
        task,
        termination_notification,
    } = spawn_local_execution(
        addresses,
        config,
        address,
        behavior,
        make_interpreter,
        publish,
    );

    if let Ok(started) = startup.await {
        Ok((
            started,
            control,
            OwnedTask {
                task: Some(task),
                cancellation,
                termination_notification,
            },
        ))
    } else {
        Err(startup_failure(task, cancellation, termination_notification).await)
    }
}

/// One launched local actor before activation: its owner authority, startup receipt, control,
/// join, and retirement notice, each independently owned.
pub(crate) struct LocalExecution<Actor, Retired, Start, Control>
where
    Actor: BehaviorSettlements,
{
    pub(crate) cancellation: OwnerCancellationAuthority,
    pub(crate) startup: oneshot::Receiver<Start>,
    pub(crate) control: Control,
    pub(crate) task: JoinHandle<LocalOutcome<Actor, Retired>>,
    pub(crate) termination_notification: oneshot::Receiver<Result<(), RetirementNotificationError>>,
}

/// Transfer the original startup authority, receipt, control, and actor join before awaiting activation.
pub(crate) fn spawn_local_execution<Actor, Interpreter, Ingress, Publication, Start, Control>(
    addresses: ActorSpace<Actor::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: Actor,
    make_interpreter: impl FnOnce(
        communication::ControlSender<Actor::Event>,
        LocalTerminalReports,
        LocalTimers<Actor::Event>,
        TerminationObservations<MailAddr, Actor::Event>,
    ) -> Interpreter,
    publish: impl FnOnce(
        LocalEnvironment<Actor, Interpreter, Ingress>,
    ) -> (
        LocalEnvironment<Actor, Interpreter, Ingress, Publication>,
        oneshot::Receiver<Start>,
        Control,
    ),
) -> LocalExecution<Actor, Interpreter::Retired, Start, Control>
where
    Actor: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Send + 'static,
    Ingress: IngressMode<Actor, Retired = User<MailAddr, BehaviorMessage<Actor>>> + 'static,
    Publication: FnOnce(ActorRef<Actor::Protocol>) + Send + 'static,
    Actor::Event: Send + 'static,
    BehaviorMessage<Actor>: Send + 'static,
    Actor::Sends: Send + 'static,
    Actor::Error: Send + 'static,
    Actor::InterpretationCustody: Send + 'static,
    Actor::SourceCustody: Send + 'static,
    <Actor::Birth as BirthMode>::Child: Send + 'static,
    Interpreter: CommitActions<Actor> + Send + 'static,
    ActionSettlementOf<Actor>: ClassifySettlement + Send,
    Interpreter::Retired: Send + 'static,
{
    let (termination_publisher, termination) = observe::pair();
    let (report_sender, selected_report) = oneshot::channel();
    let (cancellation, cancellation_request) = oneshot::channel();
    let cancellation = OwnerCancellationAuthority::new(cancellation);
    let environment = LocalEnvironment::<Actor, Interpreter, Ingress>::prepare(
        address,
        addresses,
        config,
        termination,
        cancellation_request,
        move |control, timers, observations| {
            make_interpreter(
                control,
                LocalTerminalReports::new(report_sender),
                timers,
                observations,
            )
        },
    );
    let (environment, startup, control) = publish(environment);
    let (notification_publication, termination_notification) = oneshot::channel();
    let retirement = LocalRetirement::<Actor>::new(
        TerminationPublication::new(termination_publisher, selected_report),
        notification_publication,
    );
    let actor_execution = ActorExecution::new(Driver::new(behavior, environment), retirement);
    let task = tokio::spawn(async move {
        let (outcome, refused_notification) = actor_execution.run().await;
        let outcome = settle_local_outcome(outcome).await;
        // Explicit receiver abandonment cannot preempt original owned-task settlement.
        drop(refused_notification);
        outcome
    });
    LocalExecution {
        cancellation,
        startup,
        control,
        task,
        termination_notification,
    }
}

struct LocalRetirement<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    termination: TerminationPublication<MailAddr>,
    termination_notification: oneshot::Sender<Result<(), RetirementNotificationError>>,
    behavior: core::marker::PhantomData<fn() -> B>,
}

impl<B> LocalRetirement<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn new(
        termination: TerminationPublication<MailAddr>,
        termination_notification: oneshot::Sender<Result<(), RetirementNotificationError>>,
    ) -> Self {
        Self {
            termination,
            termination_notification,
            behavior: core::marker::PhantomData,
        }
    }
}

impl<B, Descendants>
    Retirement<
        B,
        LocalResidual<B, User<MailAddr, BehaviorMessage<B>>, Descendants>,
        B::Error,
        LocalActivationRejection<MailAddr>,
        LocalRetirementRequest,
    > for LocalRetirement<B>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    type Output = (
        LocalOutcome<B, Descendants>,
        Option<RetirementNotificationError>,
    );

    fn retire(self, mut outcome: LocalOutcome<B, Descendants>) -> Self::Output {
        if let ActorExecutionOutcome::ActivationPanicked {
            residual,
            additional_failures,
            ..
        }
        | ActorExecutionOutcome::InterpreterContractFailed {
            residual,
            additional_failures,
            ..
        } = &mut outcome
            && let LocalResidual::Uncommitted {
                startup_rejection, ..
            } = residual
            && let Some(rejection) = startup_rejection.take()
        {
            // The startup rejection was selected before the cleanup attempt.
            additional_failures.insert(0, DriverError::Activation(rejection));
        }
        let publication = catch_unwind(AssertUnwindSafe(|| match &outcome {
            ActorExecutionOutcome::Completed {
                completion:
                    Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                        OwnerCancellation,
                    )),
                ..
            } => self.termination.publish_owner_cancellation(),
            ActorExecutionOutcome::Completed {
                completion:
                    Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(_)),
                ..
            } => self.termination.publish_capability_failure(),
            ActorExecutionOutcome::ActivationFailed {
                error: LocalActivationRejection::HostCommitPanicked(_),
                ..
            } => self.termination.publish_host_panic(),
            _ => self.termination.publish(&outcome),
        }));
        let notification =
            publication.map_err(|payload| RetirementNotificationError::Panicked { payload });
        let refused_notification = match self.termination_notification.send(notification) {
            Ok(()) | Err(Ok(())) => None,
            Err(Err(error)) => Some(error),
        };
        (outcome, refused_notification)
    }
}

#[cfg(test)]
#[path = "../tests/launch_whitebox/support.rs"]
mod whitebox_support;
#[cfg(test)]
use whitebox_support::ObserveActionsWithRetirement;
#[cfg(test)]
pub(crate) use whitebox_support::{
    InertCapabilities, ObserveInertActions, launch_inert, launch_inert_entity, spawn_owned_with,
    spawn_root_with,
};
#[cfg(all(test, tokio_unstable))]
#[allow(
    clippy::unwrap_used,
    reason = "poll instrumentation fixtures assert successful setup and acquired results"
)]
#[path = "../tests/launch_whitebox/independent_actor_execution.rs"]
pub(crate) mod independent_actor_execution;
#[cfg(test)]
#[path = "../tests/launch_whitebox/ordinary_owner_retirement.rs"]
mod ordinary_owner_retirement;
#[cfg(test)]
#[path = "../tests/launch_whitebox/root_join_custody.rs"]
mod root_join_custody;
#[cfg(test)]
#[path = "../tests/launch_whitebox/core.rs"]
mod tests;
#[cfg(test)]
#[path = "../tests/launch_whitebox/transitive_source_cancellation.rs"]
mod transitive_source_cancellation;
