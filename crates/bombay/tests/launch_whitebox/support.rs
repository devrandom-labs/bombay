//! Whitebox test helpers and inert capability interpreters for `crate::launch`.

use behavior::{
    ActionSettlement, ActionSettlements, Actions, Behavior, BehaviorMessage, BehaviorSettlements,
    BirthMode, ClassifySettlement, Creations, Here, InterpretSends, InterpretationProgress, Never,
    NoBirths, Protocol, SendSettlements, SourceProgress, SourceSettlementCustody,
};
use behavior_actors::ShutdownRequested;
use bombay_engine::ActionsOf;
use communication::Config;
use tokio::sync::oneshot;
use tokio::task::JoinError;

use crate::address::MailAddr;
use crate::local::environment::PrivateCommitment;
use crate::local::ingress::StandardIngress;
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::settlement::{
    ActionSettlementOf, CapabilityRetirement, CommitActions, InterpretedActionSettlement,
};
use crate::local::timers::LocalTimers;
use crate::terminal::{ActorNotificationReceipts, LocalOutcome, RetirementNotificationError};

use super::{
    ActorSpace, LocalRetirement, OwnedActor, OwnedTask, ReportedTask, RootActor, SpawnError,
    spawn_local_with, spawn_owned_entity_with,
};
use crate::termination::TerminationPublication;

impl<B> LocalRetirement<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    pub(crate) fn new(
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

impl<B, Descendants> OwnedTask<B, Descendants>
where
    B: BehaviorSettlements,
    B::Event: Send + 'static,
{
    pub(crate) async fn finish(
        self,
    ) -> (
        Result<LocalOutcome<B, Descendants>, JoinError>,
        Result<(), RetirementNotificationError>,
    ) {
        let mut owned = Some(self);
        let mut received = None;
        let mut termination_notification = None;
        Self::receive_finish(&mut owned, &mut received, &mut termination_notification).await;
        (
            received.expect("the original actor finish result was acquired"),
            termination_notification.expect("the original termination notification was acquired"),
        )
    }
}

impl<B> ReportedTask<B>
where
    B: Behavior,
{
    pub(crate) async fn receive_retirement(
        owned: &mut Option<Self>,
        received: &mut Option<Result<Result<(), JoinError>, JoinError>>,
        notifications: &mut Option<Result<ActorNotificationReceipts, oneshot::error::RecvError>>,
    ) {
        let mut own = None;
        Self::receive_retirement_with_own(owned, received, notifications, &mut own).await;
    }

    pub(crate) async fn finish(
        self,
    ) -> (
        Result<Result<(), JoinError>, JoinError>,
        Result<ActorNotificationReceipts, oneshot::error::RecvError>,
    ) {
        let Self {
            task,
            notifications,
            unread: _,
            own: _,
            cancellation,
            behavior: _,
        } = self;
        let task = task.expect("the unobserved projected child owns its original join");
        let joined = cancellation.finish(task).await;
        let notification = notifications.await;
        (joined, notification)
    }
}

#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
pub(crate) async fn spawn_owned_with<B, I>(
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
    let (PrivateCommitment { actor, acknowledge }, control, task) =
        spawn_local_with::<B, I, StandardIngress, _, _, _>(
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
        )
        .await?;
    Ok(OwnedActor {
        actor,
        control,
        task,
        binding: Some(acknowledge),
    })
}

#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
pub(crate) async fn spawn_root_with<B, I>(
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
    B::Event: behavior::InjectEvent<ShutdownRequested, behavior::Here> + Send + 'static,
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

/// Launch one local actor in a focused lower-layer test.
///
/// `commit` receives each complete action value exactly once, including
/// initialization.
#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
pub(crate) async fn launch_inert<B, F>(
    addresses: ActorSpace<B::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: B,
    commit: F,
) -> Result<RootActor<B, ()>, SpawnError<B>>
where
    B: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr>,
            Ph = Never,
            Birth = NoBirths,
            Settlements = InterpretedActionSettlement<B>,
            InterpretationCustody = <ActionsOf<B> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <ActionsOf<B> as ActionSettlements>::SourceCustody,
        > + Send
        + 'static,
    B::Event: behavior::InjectEvent<ShutdownRequested, behavior::Here> + Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    B::Sends: InterpretSends<InertCapabilities, B::Event, Here>,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    ActionSettlementOf<B>:
        SourceSettlementCustody<InertCapabilities, B::Event, Custody = B::SourceCustody> + Send,
    F: FnMut(&ActionsOf<B>) + Send + 'static,
{
    spawn_root_with(addresses, config, address, behavior, move |_, _, _, _| {
        ObserveInertActions(commit)
    })
    .await
}

/// Launch one Entity-capable actor in a focused lower-layer test.
#[expect(
    clippy::result_large_err,
    reason = "Return the complete original actor rejection by value without adding allocation."
)]
pub(crate) async fn launch_inert_entity<B, F>(
    addresses: ActorSpace<B::Protocol>,
    config: Config,
    address: MailAddr,
    behavior: B,
    commit: F,
) -> Result<OwnedActor<B, ()>, SpawnError<B>>
where
    B: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr>,
            Ph = Never,
            Birth = NoBirths,
            Settlements = InterpretedActionSettlement<B>,
            InterpretationCustody = <ActionsOf<B> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <ActionsOf<B> as ActionSettlements>::SourceCustody,
        > + Send
        + 'static,
    B::Event: behavior::InjectEvent<ShutdownRequested, behavior::Here> + Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    B::Sends: Send + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    B::Sends: InterpretSends<InertCapabilities, B::Event, Here>,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    ActionSettlementOf<B>:
        SourceSettlementCustody<InertCapabilities, B::Event, Custody = B::SourceCustody> + Send,
    F: FnMut(&ActionsOf<B>) + Send + 'static,
{
    spawn_owned_entity_with(addresses, config, address, behavior, move |_, _, _, _| {
        ObserveInertActions(commit)
    })
    .await
    .map(|mut owned| {
        owned.acknowledge_binding();
        owned
    })
}

pub(crate) struct ObserveInertActions<F>(pub(super) F);

pub(crate) struct InertCapabilities;

pub(super) struct ObserveActionsWithRetirement<F, R> {
    pub(super) observe: F,
    pub(super) retirement: R,
}

impl<B, F> CommitActions<B> for ObserveInertActions<F>
where
    B: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr>,
            Ph = Never,
            Birth = NoBirths,
            Settlements = ActionSettlement<Creations<Never>, <<B as Behavior>::Sends as SendSettlements>::Settlements, Never>,
            InterpretationCustody = <Actions<MailAddr, Never, <B as Behavior>::Sends, NoBirths> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <Actions<MailAddr, Never, <B as Behavior>::Sends, NoBirths> as ActionSettlements>::SourceCustody,
        >,
    B::Sends: InterpretSends<InertCapabilities, B::Event, Here> + Send,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    ActionSettlement<Creations<Never>, <B::Sends as SendSettlements>::Settlements, Never>:
        SourceSettlementCustody<InertCapabilities, B::Event, Custody = B::SourceCustody> + Send,
    B::Event: Send,
    F: FnMut(&Actions<MailAddr, Never, B::Sends, NoBirths>) + Send,
{
    type Retired = ();

    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, ActionSettlementOf<B>>,
        >,
    ) {
        if let Some(InterpretationProgress::Original(actions)) = progress.as_ref() {
            (self.0)(actions);
        }
        ActionsOf::<B>::interpret::<_, B::Event, Here>(progress, &mut InertCapabilities).await;
    }

    async fn offer_next(
        &mut self,
        progress: &mut Option<SourceProgress<ActionSettlementOf<B>, B::SourceCustody>>,
    ) {
        <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress {
            <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::offer_next_to_source(custody, &mut InertCapabilities).await;
        }
        <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::finish_source(progress);
    }

    async fn next_local_event(&mut self) -> Result<B::Event, JoinError> {
        core::future::pending().await
    }

    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<B::Event, ()>>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(owner) = interpreter.take() else {
            return;
        };
        *received = Some(CapabilityRetirement::without_activations(()));
        drop(owner);
    }

}

impl<B, F, R> CommitActions<B> for ObserveActionsWithRetirement<F, R>
where
    B: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr>,
            Ph = Never,
            Birth = NoBirths,
            Settlements = ActionSettlement<Creations<Never>, <<B as Behavior>::Sends as SendSettlements>::Settlements, Never>,
            InterpretationCustody = <Actions<MailAddr, Never, <B as Behavior>::Sends, NoBirths> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <Actions<MailAddr, Never, <B as Behavior>::Sends, NoBirths> as ActionSettlements>::SourceCustody,
        >,
    B::Sends: InterpretSends<InertCapabilities, B::Event, Here> + Send,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    ActionSettlement<Creations<Never>, <B::Sends as SendSettlements>::Settlements, Never>:
        SourceSettlementCustody<InertCapabilities, B::Event, Custody = B::SourceCustody> + Send,
    B::Event: Send,
    F: FnMut(&Actions<MailAddr, Never, B::Sends, NoBirths>) + Send,
    R: Send,
{
    type Retired = R;

    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, ActionSettlementOf<B>>,
        >,
    ) {
        if let Some(InterpretationProgress::Original(actions)) = progress.as_ref() {
            (self.observe)(actions);
        }
        ActionsOf::<B>::interpret::<_, B::Event, Here>(progress, &mut InertCapabilities).await;
    }

    async fn offer_next(
        &mut self,
        progress: &mut Option<SourceProgress<ActionSettlementOf<B>, B::SourceCustody>>,
    ) {
        <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::prepare_source(progress);
        if let Some(SourceProgress::Offering(custody)) = progress {
            <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::offer_next_to_source(custody, &mut InertCapabilities).await;
        }
        <ActionSettlementOf<B> as SourceSettlementCustody<InertCapabilities, B::Event>>::finish_source(progress);
    }

    async fn next_local_event(&mut self) -> Result<B::Event, JoinError> {
        core::future::pending().await
    }

    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<B::Event, R>>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(owner) = interpreter.take() else {
            return;
        };
        *received = Some(CapabilityRetirement::without_activations(owner.retirement));
        drop(owner.observe);
    }

}
