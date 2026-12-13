use crate::address::MailAddr;
use crate::local::endpoint::ActorRef;
use crate::local::execution::{
    ActivationTasks, LocalRetirementRequest, OwnerCancellation, close_owner_cancellation,
};
use crate::local::ingress::{
    Admission, AdmissionClosure, IngressMode, LocalInbox, StandardIngress, collect_retired_ingress,
};
use crate::local::observation::TerminationObservations;
use crate::local::settlement::{ActionSettlementOf, CapabilityRetirement, CommitActions};
use crate::local::timers::LocalTimers;
use crate::observe::Observation;
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
};
use behavior::{
    Behavior, BehaviorAddr, BehaviorMessage, BehaviorSettlements, ClassifySettlement,
    Interpretation, InterpretationProgress, Never, Protocol, SourceCustody, SourceProgress,
};
use bombay_address::{AddressSpace, ClaimError, Lease, Reservation};
use bombay_engine::{ActionsOf, ActiveEnvironment, Environment};
use communication::{Config, Consumer, ControlSender, Drained, Received, mailbox_channel};
use core::future::{pending, poll_fn};
use core::hash::Hash;
use core::ops::ControlFlow;
use core::pin::{Pin, pin};
use core::task::Poll;
use std::any::Any;
use std::sync::{Arc, Weak};
use std::time::Instant;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::task::{JoinError, coop};

impl<B, U, Descendants> LocalResidual<B, U, Descendants>
where
    B: BehaviorSettlements,
    B::Event: Send + 'static,
{
    /// Settle the actual surviving residual without moving its lanes into an attempt.
    pub(crate) async fn receive_activation_tasks(&mut self) {
        let resources = match self {
            Self::Prepared { resources }
            | Self::Uncommitted { resources, .. }
            | Self::Retired { resources, .. } => resources,
        };
        resources
            .activation_tasks
            .receive_settlement(
                &mut resources.ingress.control,
                &mut resources.capability_failures,
            )
            .await;
    }

    #[cfg(test)]
    pub(crate) async fn settle_activation_tasks(mut self) -> Self {
        self.receive_activation_tasks().await;
        self
    }
}

impl<B, I, M> LocalEnvironment<B, I, M, fn(ActorRef<B::Protocol>)>
where
    B: BehaviorSettlements<Ph = Never>,
    M: IngressMode<B>,
    I: CommitActions<B>,
    BehaviorAddr<B>: Hash,
    BehaviorAddr<B>: Hash,
    B::Event: Send + 'static,
{
    /// Prepare one concrete ingress mode and construct its interpreter with a
    /// clone of the control-lane capability for this exact incarnation.
    pub(crate) fn prepare(
        address: BehaviorAddr<B>,
        addresses: AddressSpace<BehaviorAddr<B>, ActorRef<B::Protocol>>,
        config: Config,
        termination: Observation<Termination<BehaviorAddr<B>>>,
        owner_cancellation: oneshot::Receiver<OwnerCancellation>,
        make_interpreter: impl FnOnce(
            ControlSender<B::Event>,
            LocalTimers<B::Event>,
            TerminationObservations<BehaviorAddr<B>, B::Event>,
        ) -> I,
    ) -> Self {
        // Ordinary control and user ingress share service; source settlement
        // separately receives controls only and preserves its causal barrier.
        let (control_liveness, owner, mailbox, consumer) =
            mailbox_channel::<B::Event, M::Item>(config.with_aging_cap(1));
        let control_liveness = Arc::new(control_liveness);
        let admission = Arc::new(Admission::new(owner));
        let endpoint = ActorRef::new(
            address,
            M::endpoint(mailbox, Arc::downgrade(&admission)),
            termination,
        );
        let timers = LocalTimers::new();
        let observations = TerminationObservations::new();
        let interpreter = make_interpreter((*control_liveness).clone(), timers, observations);
        Self {
            address,
            addresses,
            endpoint,
            consumer: Some(consumer),
            admission,
            control_liveness: Some(control_liveness),
            interpreter: Some(interpreter),
            owner_cancellation: Some(owner_cancellation),
            commitment: None,
            publication_notice: PublicationNotice::Unobserved,
            reservation: None,
            acknowledgement: None,
            acknowledged: None,
            initialization: None,
            activation_rejection: None,
            retirement: None,
            retired_ingress: None,
            unread_owner_cancellation: None,
            residual: None,
        }
    }
}

impl<B, I, M, P> LocalEnvironment<B, I, M, P>
where
    B: BehaviorSettlements<Ph = Never>,
    M: IngressMode<B>,
    I: CommitActions<B>,
    BehaviorAddr<B>: Hash,
{
    pub(crate) fn control(&self) -> ControlSender<B::Event> {
        (**self
            .control_liveness
            .as_ref()
            .expect("the prepared incarnation owns its control lane"))
        .clone()
    }

    pub(crate) fn shutdown_control(&self) -> Weak<ControlSender<B::Event>> {
        Arc::downgrade(
            self.control_liveness
                .as_ref()
                .expect("the prepared incarnation owns its control lane"),
        )
    }

    pub(crate) fn with_private_commitment(
        mut self,
        commitment: oneshot::Sender<PrivateCommitment<B::Protocol>>,
    ) -> Self {
        self.commitment = Some(commitment);
        self
    }

    pub(crate) fn publish_with<N>(self, notice: N) -> LocalEnvironment<B, I, M, N> {
        LocalEnvironment {
            address: self.address,
            addresses: self.addresses,
            endpoint: self.endpoint,
            consumer: self.consumer,
            admission: self.admission,
            control_liveness: self.control_liveness,
            interpreter: self.interpreter,
            owner_cancellation: self.owner_cancellation,
            commitment: self.commitment,
            publication_notice: PublicationNotice::Notify(notice),
            reservation: self.reservation,
            acknowledgement: self.acknowledgement,
            acknowledged: self.acknowledged,
            initialization: self.initialization,
            activation_rejection: self.activation_rejection,
            retirement: self.retirement,
            retired_ingress: self.retired_ingress,
            unread_owner_cancellation: self.unread_owner_cancellation,
            residual: self.residual,
        }
    }
}

impl<B, I, M, P> LocalEnvironment<B, I, M, P>
where
    B: BehaviorSettlements<Ph = Never>,
    B::Event: Send,
    B::Settlements: Send,
    B::InterpretationCustody: Send,
    BehaviorAddr<B>: Hash + Send,
    BehaviorMessage<B>: Send,
    B::Sends: Send,
    <B::Birth as behavior::BirthMode>::Child: Send,
    M: IngressMode<B>,
    M::Retired: Send,
    I: CommitActions<B> + Send,
    I::Retired: Send,
    P: Send,
{
    async fn receive_retirement(&mut self) {
        if self.residual.is_some() {
            return;
        }
        if let Some(receiver) = self.owner_cancellation.take() {
            self.unread_owner_cancellation = close_owner_cancellation(receiver);
        }
        match self.admission.close() {
            AdmissionClosure::Closed | AdmissionClosure::AlreadyClosed => {}
        }
        if self.retired_ingress.is_none()
            && let Some(consumer) = self.consumer.take()
        {
            self.retired_ingress = Some(collect_retired_ingress::<B, M>(consumer));
        }
        I::receive_retirement(&mut self.interpreter, &mut self.retirement).await;
        if self.interpreter.is_some() {
            return;
        }
        // Concrete standard mailbox/address/oneshot retirement has no user callback.
        // Selected report refusal is already an acquired outside result.
        drop(self.reservation.take());
        drop(self.acknowledgement.take());
        drop(self.commitment.take());
        drop(self.control_liveness.take());
        match (self.retirement.take(), self.retired_ingress.take()) {
            (Some(capabilities), Some(ingress)) => {
                let resources = RetirementResources::new(
                    ingress,
                    capabilities,
                    self.unread_owner_cancellation.take(),
                );
                self.residual = Some(match self.initialization.take() {
                    Some(initialization) => LocalResidual::Uncommitted {
                        startup_rejection: None,
                        initialization,
                        resources,
                    },
                    None => LocalResidual::Prepared { resources },
                });
            }
            (retirement, ingress) => {
                self.retirement = retirement;
                self.retired_ingress = ingress;
            }
        }
    }
}

#[allow(
    refining_impl_trait,
    reason = "Bombay's concrete Tokio environment refines executor-neutral Engine futures"
)]
impl<B, I, M, P> Environment<B> for LocalEnvironment<B, I, M, P>
where
    B: BehaviorSettlements<Ph = Never> + Send,
    M: IngressMode<B>,
    M::Retired: Send,
    BehaviorAddr<B>: Hash + Clone + Send + Sync,
    B::Event: Send,
    B::Sends: Send,
    <B::Birth as behavior::BirthMode>::Child: Send,
    <BehaviorAddr<B> as behavior::Address>::Nonce: Send,
    BehaviorMessage<B>: Send,
    I: CommitActions<B> + Send,
    I::Retired: Send,
    P: FnOnce(ActorRef<B::Protocol>) + Send,
    ActionSettlementOf<B>: ClassifySettlement + Send,
    B::InterpretationCustody: Send,
    B::SourceCustody: Send,
{
    type Active = ActiveLocalEnvironment<B, I, M, P>;
    type Settlement = ActionSettlementOf<B>;
    type RetirementRequest = LocalRetirementRequest;
    type Error = LocalActivationRejection<BehaviorAddr<B>>;
    type Residual = LocalResidual<B, M::Retired, I::Retired>;

    #[expect(
        clippy::too_many_lines,
        reason = "one affine activation preserves original address rejection, private acknowledgement, pending input and received result at every owning cut"
    )]
    async fn activate(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<B>>,
        received: &mut Option<
            Result<(Self::Active, Interpretation<Self::Settlement>), (Self::Error, Self::Residual)>,
        >,
    ) {
        if received.is_some() {
            return;
        }
        let Some(owner) = environment.as_mut() else {
            return;
        };
        match (&owner.initialization, actions.as_ref()) {
            (Some(_), Some(_)) | (None, None) => return,
            (None, Some(_)) => {
                owner.initialization = actions.take().map(InterpretationProgress::Original);
            }
            (Some(_), None) => {}
        }
        if owner.residual.is_some() {
            return;
        }
        if let Some(interpreter) = owner.interpreter.as_mut() {
            interpreter.initialize();
        }
        if owner.activation_rejection.is_none() && owner.reservation.is_none() {
            match owner.addresses.try_reserve(owner.address) {
                Ok(reservation) => owner.reservation = Some(reservation),
                Err(error) => {
                    owner.activation_rejection = Some(LocalActivationRejection::Address(error));
                }
            }
        }
        if owner.activation_rejection.is_none() {
            if let Some(commitment) = owner.commitment.take() {
                let (acknowledge, acknowledged) = oneshot::channel();
                owner.acknowledgement = Some(acknowledged);
                match commitment.send(PrivateCommitment {
                    actor: owner.endpoint.clone(),
                    acknowledge,
                }) {
                    Ok(()) => {}
                    Err(unaccepted_commitment) => {
                        // Existing BindingAbandoned policy discharges only this
                        // never-published endpoint clone and returned ACK sender.
                        drop(unaccepted_commitment);
                        owner.activation_rejection =
                            Some(LocalActivationRejection::BindingAbandoned);
                    }
                }
            }
            if owner.activation_rejection.is_none() && owner.acknowledgement.is_some() {
                poll_fn(|context| {
                    let acknowledgement = owner
                        .acknowledgement
                        .as_mut()
                        .expect("the same private ACK remains borrowed");
                    match Pin::new(acknowledgement).poll(context) {
                        Poll::Pending => Poll::Pending,
                        Poll::Ready(acknowledged) => {
                            owner.acknowledged = Some(acknowledged);
                            Poll::Ready(())
                        }
                    }
                })
                .await;
                drop(owner.acknowledgement.take());
                if matches!(owner.acknowledged, Some(Err(_))) {
                    owner.activation_rejection = Some(LocalActivationRejection::BindingAbandoned);
                }
            }
        }
        if owner.activation_rejection.is_some() {
            owner.receive_retirement().await;
            let Some(owner) = environment.take() else {
                return;
            };
            match owner {
                Self {
                    activation_rejection: Some(error),
                    residual: Some(residual),
                    consumer: None,
                    interpreter: None,
                    retirement: None,
                    retired_ingress: None,
                    ..
                } => *received = Some(Err((error, residual))),
                owner => *environment = Some(owner),
            }
            return;
        }
        let Some(interpreter) = owner.interpreter.as_mut() else {
            return;
        };
        interpreter.commit(&mut owner.initialization).await;
        // An incomplete unit return retains the actual phase for retirement.
        let Some(owner) = environment.take() else {
            return;
        };
        match owner {
            Self {
                consumer: Some(consumer),
                interpreter: Some(interpreter),
                initialization: Some(InterpretationProgress::Completed(interpretation)),
                reservation: Some(reservation),
                control_liveness: Some(control_liveness),
                owner_cancellation: Some(owner_cancellation),
                acknowledgement: None,
                activation_rejection: None,
                retirement: None,
                retired_ingress: None,
                residual: None,
                endpoint,
                admission,
                publication_notice,
                ..
            } => {
                let active = ActiveLocalEnvironment {
                    inbox: LocalInbox::new(consumer),
                    next_event_source: EventSource::Mailbox,
                    next_settlement_source: SettlementSource::Control,
                    admission,
                    control_liveness: Some(control_liveness),
                    interpreter: Some(interpreter),
                    owner_cancellation: Some(owner_cancellation),
                    publication: Some(Publication::Pending {
                        reservation,
                        publication_notice,
                        endpoint,
                    }),
                    interpretation: None,
                    source: None,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                    retirement: None,
                    retired_ingress: None,
                    unread_owner_cancellation: None,
                };
                *received = Some(Ok((active, interpretation)));
            }
            owner => *environment = Some(owner),
        }
    }

    async fn retire(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<B>>,
        received: &mut Option<Self::Residual>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(owner) = environment.as_mut() else {
            return;
        };
        if actions.is_some() {
            if owner.initialization.is_some() || owner.residual.is_some() {
                return;
            }
            owner.initialization = actions.take().map(InterpretationProgress::Original);
        }
        owner.receive_retirement().await;
        let Some(owner) = environment.take() else {
            return;
        };
        match owner {
            Self {
                activation_rejection,
                residual: Some(mut residual),
                consumer: None,
                interpreter: None,
                retirement: None,
                retired_ingress: None,
                ..
            } if activation_rejection.is_none()
                || matches!(residual, LocalResidual::Uncommitted { .. }) =>
            {
                if let LocalResidual::Uncommitted {
                    startup_rejection, ..
                } = &mut residual
                {
                    *startup_rejection = activation_rejection;
                }
                *received = Some(residual);
            }
            owner => *environment = Some(owner),
        }
    }
}

#[allow(
    refining_impl_trait,
    reason = "Bombay's concrete Tokio environment refines executor-neutral Engine futures"
)]
impl<B, I, M, P> ActiveEnvironment<B> for ActiveLocalEnvironment<B, I, M, P>
where
    B: BehaviorSettlements<Ph = Never> + Send,
    M: IngressMode<B>,
    M::Retired: Send,
    BehaviorAddr<B>: Hash + Send + Sync,
    B::Event: Send,
    B::Sends: Send,
    <B::Birth as behavior::BirthMode>::Child: Send,
    <BehaviorAddr<B> as behavior::Address>::Nonce: Send,
    BehaviorMessage<B>: Send,
    I: CommitActions<B> + Send,
    I::Retired: Send,
    P: FnOnce(ActorRef<B::Protocol>) + Send,
    ActionSettlementOf<B>: ClassifySettlement + Send,
    B::InterpretationCustody: Send,
    B::SourceCustody: Send,
{
    type Settlement = ActionSettlementOf<B>;
    type RetirementRequest = LocalRetirementRequest;
    type Residual = LocalResidual<B, M::Retired, I::Retired>;

    // Ready owner cancellation precedes ingress and capability event acquisition.
    // It moves once into the Driver's disposition; queued ingress remains owned.
    async fn next(&mut self) -> ControlFlow<LocalRetirementRequest, Option<B::Event>> {
        enum Acquired<E, U> {
            Mailbox(Option<Received<E, U>>),
            Local(Result<E, JoinError>),
            Deadline,
            OwnerCancellation(Option<OwnerCancellation>),
        }

        loop {
            let cancellation = async {
                match self.owner_cancellation.as_mut() {
                    Some(receiver) => receiver.await.ok(),
                    None => pending().await,
                }
            };
            let interpreter = self
                .interpreter
                .as_mut()
                .expect("the active incarnation owns its interpreter");
            let deadline = interpreter.next_deadline();
            let acquired = {
                let mut cancellation = pin!(cancellation);
                // Custom ingress must share Tokio's budget with Sleep and JoinSet.
                let mut mailbox = pin!(coop::cooperative(self.inbox.recv()));
                let mut local = pin!(interpreter.next_local_event());
                let mut timer = pin!(async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                        None => pending().await,
                    }
                });
                poll_fn(|context| {
                    if let Poll::Ready(request) = cancellation.as_mut().poll(context) {
                        return Poll::Ready(Acquired::OwnerCancellation(request));
                    }
                    for source in self.next_event_source.order() {
                        let acquired = match source {
                            EventSource::Mailbox => {
                                mailbox.as_mut().poll(context).map(Acquired::Mailbox)
                            }
                            EventSource::Local => local.as_mut().poll(context).map(Acquired::Local),
                            EventSource::Timer => {
                                timer.as_mut().poll(context).map(|()| Acquired::Deadline)
                            }
                        };
                        if acquired.is_ready() {
                            return acquired;
                        }
                    }
                    Poll::Pending
                })
                .await
            };
            let received = match acquired {
                Acquired::OwnerCancellation(Some(cancellation)) => {
                    self.owner_cancellation = None;
                    return ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(
                        cancellation,
                    ));
                }
                Acquired::OwnerCancellation(None) => {
                    self.owner_cancellation = None;
                    continue;
                }
                Acquired::Local(Ok(event)) => {
                    self.next_event_source = EventSource::Timer;
                    return ControlFlow::Continue(Some(event));
                }
                Acquired::Local(Err(failure)) => {
                    return ControlFlow::Break(LocalRetirementRequest::CapabilityFailed(failure));
                }
                Acquired::Deadline => {
                    if let Some(event) = self
                        .interpreter
                        .as_mut()
                        .expect("the active incarnation owns its interpreter")
                        .pop_due(Instant::now())
                    {
                        self.next_event_source = EventSource::Mailbox;
                        return ControlFlow::Continue(Some(event));
                    }
                    continue;
                }
                Acquired::Mailbox(Some(received)) => {
                    self.next_event_source = EventSource::Local;
                    received
                }
                Acquired::Mailbox(None) => return ControlFlow::Continue(None),
            };
            match received {
                Received::Control(event) => return ControlFlow::Continue(Some(event)),
                Received::User(item) => {
                    if let Some(event) = M::into_event(item) {
                        return ControlFlow::Continue(Some(event));
                    }
                }
                Received::UserLaneClosed => {
                    // This closes only the bounded user lane. Control events
                    // remain admissible until the complete consumer closes.
                }
            }
        }
    }

    // The same owner request precedes the next source fold. An interpretation
    // already in flight completes before this acquisition boundary is reached.
    async fn next_source(&mut self) -> ControlFlow<LocalRetirementRequest, Option<B::Event>> {
        loop {
            let cancellation = async {
                match self.owner_cancellation.as_mut() {
                    Some(receiver) => receiver.await.ok(),
                    None => pending().await,
                }
            };
            let acquired = {
                let mut cancellation = pin!(cancellation);
                let mut mailbox = pin!(coop::cooperative(self.inbox.recv_source()));
                let mut local = pin!(
                    self.interpreter
                        .as_mut()
                        .expect("the active incarnation owns its interpreter")
                        .next_local_event()
                );
                poll_fn(|context| {
                    if let Poll::Ready(request) = cancellation.as_mut().poll(context) {
                        return Poll::Ready(Err(request));
                    }
                    for source in self.next_settlement_source.order() {
                        let event = match source {
                            SettlementSource::Control => mailbox.as_mut().poll(context).map(Ok),
                            SettlementSource::Local => {
                                local.as_mut().poll(context).map(|event| event.map(Some))
                            }
                        };
                        if let Poll::Ready(event) = event {
                            return Poll::Ready(Ok((source, event)));
                        }
                    }
                    Poll::Pending
                })
                .await
            };
            match acquired {
                Err(request) => {
                    self.owner_cancellation = None;
                    if let Some(request) = request {
                        return ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(
                            request,
                        ));
                    }
                }
                Ok((source, event)) => {
                    self.next_settlement_source = match source {
                        SettlementSource::Control => SettlementSource::Local,
                        SettlementSource::Local => SettlementSource::Control,
                    };
                    return match event {
                        Ok(event) => ControlFlow::Continue(event),
                        Err(failure) => {
                            ControlFlow::Break(LocalRetirementRequest::CapabilityFailed(failure))
                        }
                    };
                }
            }
        }
    }

    async fn apply(
        &mut self,
        actions: &mut Option<ActionsOf<B>>,
        received: &mut Option<Interpretation<Self::Settlement>>,
    ) {
        if received.is_some() {
            return;
        }
        match (&self.interpretation, actions.as_ref()) {
            (Some(_), Some(_)) | (None, None) => return,
            (None, Some(_)) => {
                self.interpretation = actions.take().map(InterpretationProgress::Original);
            }
            (Some(_), None) => {}
        }
        let Some(interpreter) = self.interpreter.as_mut() else {
            return;
        };
        interpreter.commit(&mut self.interpretation).await;
        match self.interpretation.take() {
            Some(InterpretationProgress::Completed(interpretation)) => {
                *received = Some(interpretation);
            }
            interpretation => self.interpretation = interpretation,
        }
    }

    #[cfg(feature = "durable")]
    fn take_application_retirement(&mut self) -> Option<Self::RetirementRequest> {
        self.interpreter.as_ref()?.commit_retirement()?;
        let request = self.owner_cancellation.as_mut()?.try_recv().ok()?;
        self.owner_cancellation = None;
        Some(LocalRetirementRequest::OwnerCancellation(request))
    }

    async fn offer_next(
        &mut self,
        settlement: &mut Option<Self::Settlement>,
        received: &mut Option<SourceCustody<Self::Settlement>>,
    ) {
        if received.is_some() {
            return;
        }
        match (&self.source, settlement.as_ref()) {
            (Some(_), Some(_)) | (None, None) => return,
            (None, Some(_)) => self.source = settlement.take().map(SourceProgress::Original),
            (Some(_), None) => {}
        }
        let Some(interpreter) = self.interpreter.as_mut() else {
            return;
        };
        interpreter.offer_next(&mut self.source).await;
        match self.source.take() {
            Some(SourceProgress::Completed(source)) => *received = Some(source),
            source => self.source = source,
        }
    }

    fn publish(&mut self) -> ControlFlow<Self::RetirementRequest, ()> {
        if let Some(receiver) = self.owner_cancellation.as_mut() {
            match receiver.try_recv() {
                Ok(request) => {
                    self.owner_cancellation = None;
                    return ControlFlow::Break(LocalRetirementRequest::OwnerCancellation(request));
                }
                Err(TryRecvError::Closed) => self.owner_cancellation = None,
                Err(TryRecvError::Empty) => {}
            }
        }
        let publication = self.publication.take();
        match publication {
            Some(Publication::Pending {
                reservation,
                publication_notice,
                endpoint,
            }) => {
                let lease = reservation.publish(endpoint.clone());
                self.publication = Some(Publication::Published(lease));
                if let PublicationNotice::Notify(notice) = publication_notice {
                    notice(endpoint);
                }
            }
            Some(Publication::Published(lease)) => {
                self.publication = Some(Publication::Published(lease));
                unreachable!("the Driver publishes one installed incarnation exactly once")
            }
            None => unreachable!("publication requires its original pending or published fact"),
        }
        ControlFlow::Continue(())
    }

    async fn retire(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<B>>,
        interpretation: &mut Option<Interpretation<Self::Settlement>>,
        source: &mut Option<SourceCustody<Self::Settlement>>,
        source_index: &mut Option<usize>,
        ingress: &mut Option<ControlFlow<Self::RetirementRequest, Option<B::Event>>>,
        settlements: &mut Option<Vec<Self::Settlement>>,
        received: &mut Option<Self::Residual>,
    ) {
        if received.is_some() {
            return;
        }
        let Some(owner) = environment.as_mut() else {
            return;
        };
        if settlements.is_none() {
            return;
        }
        // Independent coexisting originals are incomplete. Preserve both owners,
        // rather than replacing either slot or calling them a completed receipt.
        if (owner.interpretation.is_some() && actions.is_some())
            || (owner.received_interpretation.is_some() && interpretation.is_some())
            || (owner.received_source.is_some() && source.is_some())
            || (owner.source_index.is_some() && source_index.is_some())
            || (owner.acquired_ingress.is_some() && ingress.is_some())
        {
            return;
        }
        if actions.is_some() {
            owner.interpretation = actions.take().map(InterpretationProgress::Original);
        }
        if owner.received_interpretation.is_none() {
            owner.received_interpretation = interpretation.take();
        }
        if owner.received_source.is_none() {
            owner.received_source = source.take();
        }
        if owner.source_index.is_none() {
            owner.source_index = source_index.take();
        }
        if owner.acquired_ingress.is_none() {
            owner.acquired_ingress = ingress.take();
        }
        if let Some(receiver) = owner.owner_cancellation.take() {
            owner.unread_owner_cancellation = close_owner_cancellation(receiver);
        }
        match owner.admission.close() {
            AdmissionClosure::Closed | AdmissionClosure::AlreadyClosed => {}
        }
        if owner.retired_ingress.is_none() {
            owner.retired_ingress = owner.inbox.drain();
        }
        I::receive_retirement(&mut owner.interpreter, &mut owner.retirement).await;
        if owner.interpreter.is_some() {
            return;
        }
        // These concrete standard owners retire before the semantic result.
        drop(owner.control_liveness.take());
        drop(owner.publication.take());
        let Some(owner) = environment.take() else {
            return;
        };
        match owner {
            Self {
                interpreter: None,
                retirement: Some(capabilities),
                retired_ingress: Some(ingress),
                interpretation,
                source,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                unread_owner_cancellation,
                ..
            } => {
                let original_settlements = settlements
                    .take()
                    .expect("the original settlement history remained outside all waits");
                *received = Some(LocalResidual::Retired {
                    interpretation,
                    source,
                    received_interpretation,
                    received_source,
                    source_index,
                    acquired_ingress,
                    settlements: original_settlements,
                    resources: RetirementResources::new(
                        ingress,
                        capabilities,
                        unread_owner_cancellation,
                    ),
                });
            }
            owner => *environment = Some(owner),
        }
    }
}

// Field order keeps ingress, tasks, descendants, and the original failures in their
// established drop order when a residual is abandoned.
pub(crate) struct RetirementResources<Event, User, Descendants> {
    pub(crate) ingress: Drained<Event, User>,
    pub(crate) activation_tasks: ActivationTasks<Event>,
    pub(crate) descendants: Descendants,
    pub(crate) operation_failures: ActorFailureAssessment,
    pub(crate) descendant_report: ActorRetirementReport,
    pub(crate) capability_failures: Vec<JoinError>,
    pub(crate) terminal_report: Option<Result<(), Termination<MailAddr>>>,
    pub(crate) retirement_failures: Vec<Box<dyn Any + Send>>,
    pub(crate) unread_owner_cancellation: Option<()>,
}

impl<Event, User, Descendants> RetirementResources<Event, User, Descendants> {
    fn new(
        ingress: Drained<Event, User>,
        capabilities: CapabilityRetirement<Event, Descendants>,
        unread_owner_cancellation: Option<()>,
    ) -> Self {
        let CapabilityRetirement {
            activation_tasks,
            descendants,
            operation_failures,
            descendant_report,
            terminal_report,
            retirement_failures,
        } = capabilities;
        Self {
            ingress,
            activation_tasks,
            descendants,
            operation_failures,
            descendant_report,
            capability_failures: Vec::new(),
            terminal_report,
            retirement_failures,
            unread_owner_cancellation,
        }
    }

    fn retirement_report(&self, progress: ActorFailureAssessment) -> ActorRetirementReport {
        let retirement = if self.activation_tasks.is_empty() {
            RetirementAssessment::Established
        } else {
            RetirementAssessment::NotEstablished
        };
        let native_failures = if !self.capability_failures.is_empty()
            || !self.retirement_failures.is_empty()
            || matches!(self.terminal_report, Some(Err(_)))
        {
            ActorFailureAssessment::FailuresFound
        } else if !self.activation_tasks.is_empty() {
            ActorFailureAssessment::Incomplete
        } else {
            ActorFailureAssessment::NoFailuresFound
        };
        ActorRetirementReport::new(
            retirement,
            self.operation_failures
                .combine(progress)
                .combine(native_failures),
        )
        .combine(self.descendant_report)
    }
}

#[allow(
    dead_code,
    reason = "the task owner destroys retained actor custody after assessing it; in-crate kernel tests inspect every field"
)]
pub(crate) enum LocalResidual<B: BehaviorSettlements, U, Descendants = ()> {
    Prepared {
        resources: RetirementResources<B::Event, U, Descendants>,
    },
    Uncommitted {
        initialization:
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>,
        startup_rejection: Option<LocalActivationRejection<BehaviorAddr<B>>>,
        resources: RetirementResources<B::Event, U, Descendants>,
    },
    Retired {
        interpretation:
            Option<InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>>,
        source: Option<SourceProgress<B::Settlements, B::SourceCustody>>,
        settlements: Vec<B::Settlements>,
        received_interpretation: Option<Interpretation<B::Settlements>>,
        received_source: Option<SourceCustody<B::Settlements>>,
        source_index: Option<usize>,
        acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
        resources: RetirementResources<B::Event, U, Descendants>,
    },
}

impl<B: BehaviorSettlements, U, Descendants> LocalResidual<B, U, Descendants> {
    /// Take the user messages the mailbox still held when the actor retired.
    pub(crate) fn take_unread(&mut self) -> Vec<U> {
        let (Self::Prepared { resources }
        | Self::Uncommitted { resources, .. }
        | Self::Retired { resources, .. }) = self;
        core::mem::take(&mut resources.ingress.user)
    }

    /// These residuals cross the standard interpreter, mailbox and address retirement barrier.
    /// Joined task custody and acquired descendant proof complete the independent resource axis.
    pub(crate) fn retirement_report(&self) -> ActorRetirementReport {
        let (resources, progress) = match self {
            Self::Prepared { resources } => (resources, ActorFailureAssessment::NoFailuresFound),
            Self::Uncommitted {
                initialization,
                resources,
                ..
            } => {
                let progress = match initialization {
                    InterpretationProgress::Original(_)
                    | InterpretationProgress::Interpreting(_) => ActorFailureAssessment::Incomplete,
                    InterpretationProgress::Completed(Interpretation::Corrupt(_)) => {
                        ActorFailureAssessment::FailuresFound
                    }
                    InterpretationProgress::Completed(Interpretation::Complete(_)) => {
                        ActorFailureAssessment::NoFailuresFound
                    }
                };
                (resources, progress)
            }
            Self::Retired {
                interpretation,
                source,
                received_interpretation,
                received_source,
                acquired_ingress,
                resources,
                ..
            } => {
                let interpretation = match interpretation {
                    Some(
                        InterpretationProgress::Original(_)
                        | InterpretationProgress::Interpreting(_),
                    ) => ActorFailureAssessment::Incomplete,
                    Some(InterpretationProgress::Completed(Interpretation::Corrupt(_))) => {
                        ActorFailureAssessment::FailuresFound
                    }
                    Some(InterpretationProgress::Completed(Interpretation::Complete(_))) | None => {
                        ActorFailureAssessment::NoFailuresFound
                    }
                };
                let source = match source {
                    Some(
                        SourceProgress::Original(_)
                        | SourceProgress::Offering(_)
                        | SourceProgress::Completed(SourceCustody::Admitted(_)),
                    ) => ActorFailureAssessment::Incomplete,
                    Some(SourceProgress::Completed(SourceCustody::Closed(_))) => {
                        ActorFailureAssessment::FailuresFound
                    }
                    Some(SourceProgress::Completed(
                        SourceCustody::Exhausted(_) | SourceCustody::Retained(_),
                    ))
                    | None => ActorFailureAssessment::NoFailuresFound,
                };
                let acquired =
                    if matches!(received_interpretation, Some(Interpretation::Corrupt(_)))
                        || matches!(
                            acquired_ingress,
                            Some(ControlFlow::Break(
                                LocalRetirementRequest::CapabilityFailed(_)
                            ))
                        )
                    {
                        ActorFailureAssessment::FailuresFound
                    } else {
                        match received_source {
                            Some(SourceCustody::Closed(_)) => ActorFailureAssessment::FailuresFound,
                            Some(SourceCustody::Admitted(_)) => ActorFailureAssessment::Incomplete,
                            Some(SourceCustody::Exhausted(_) | SourceCustody::Retained(_))
                            | None => ActorFailureAssessment::NoFailuresFound,
                        }
                    };
                (resources, interpretation.combine(source).combine(acquired))
            }
        };
        resources.retirement_report(progress)
    }
}

/// Exact failure selected by the concrete local activation owner.
///
/// The address rejection, abandoned private binding, and original native
/// commitment panic remain distinct, including in ordered later Driver failures.
#[derive(Debug)]
pub enum LocalActivationRejection<A> {
    Address(ClaimError<A>),
    BindingAbandoned,
    /// Commitment unwound; the actual original partial initialization remains in the residual.
    HostCommitPanicked(Box<dyn Any + Send>),
}

/// One privately committed actor reference and its affine binding acknowledgement.
pub(crate) struct PrivateCommitment<P: Protocol> {
    pub(crate) actor: ActorRef<P>,
    pub(crate) acknowledge: oneshot::Sender<()>,
}

/// The prepared local half of one mailbox-backed behavior generation.
pub(crate) struct LocalEnvironment<
    B: BehaviorSettlements<Ph = Never>,
    I,
    Mode = StandardIngress,
    Notice = fn(ActorRef<<B as Behavior>::Protocol>),
> where
    Mode: IngressMode<B>,
    I: CommitActions<B>,
    BehaviorAddr<B>: Hash,
{
    address: BehaviorAddr<B>,
    addresses: AddressSpace<BehaviorAddr<B>, ActorRef<B::Protocol>>,
    endpoint: ActorRef<B::Protocol>,
    consumer: Option<Consumer<B::Event, Mode::Item>>,
    admission: Arc<Admission<Mode::Item>>,
    control_liveness: Option<Arc<ControlSender<B::Event>>>,
    interpreter: Option<I>,
    owner_cancellation: Option<oneshot::Receiver<OwnerCancellation>>,
    commitment: Option<oneshot::Sender<PrivateCommitment<B::Protocol>>>,
    publication_notice: PublicationNotice<Notice>,
    reservation: Option<Reservation<BehaviorAddr<B>, ActorRef<B::Protocol>>>,
    acknowledgement: Option<oneshot::Receiver<()>>,
    acknowledged: Option<Result<(), oneshot::error::RecvError>>,
    initialization:
        Option<InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>>,
    activation_rejection: Option<LocalActivationRejection<BehaviorAddr<B>>>,
    retirement: Option<CapabilityRetirement<B::Event, I::Retired>>,
    retired_ingress: Option<Drained<B::Event, Mode::Retired>>,
    unread_owner_cancellation: Option<()>,
    residual: Option<LocalResidual<B, Mode::Retired, I::Retired>>,
}

enum PublicationNotice<P> {
    Unobserved,
    Notify(P),
}

enum Publication<P, A: Eq + Hash, Endpoint> {
    Pending {
        reservation: Reservation<A, Endpoint>,
        publication_notice: PublicationNotice<P>,
        endpoint: Endpoint,
    },
    Published(Lease<A, Endpoint>),
}

/// Next service entitlement; pending polls never advance it.
#[derive(Clone, Copy)]
enum EventSource {
    Mailbox,
    Local,
    Timer,
}

impl EventSource {
    fn order(self) -> [Self; 3] {
        match self {
            Self::Mailbox => [Self::Mailbox, Self::Local, Self::Timer],
            Self::Local => [Self::Local, Self::Timer, Self::Mailbox],
            Self::Timer => [Self::Timer, Self::Mailbox, Self::Local],
        }
    }
}

// Settlement has its own eligibility set and must not reset ordinary service.
#[derive(Clone, Copy)]
enum SettlementSource {
    Control,
    Local,
}

impl SettlementSource {
    fn order(self) -> [Self; 2] {
        match self {
            Self::Control => [Self::Control, Self::Local],
            Self::Local => [Self::Local, Self::Control],
        }
    }
}

/// The only local value with mailbox ingress and address ownership.
pub(crate) struct ActiveLocalEnvironment<
    B: BehaviorSettlements<Ph = Never>,
    I,
    M = StandardIngress,
    P = fn(ActorRef<<B as Behavior>::Protocol>),
> where
    BehaviorAddr<B>: Hash,
    BehaviorMessage<B>: Send,
    M: IngressMode<B>,
    I: CommitActions<B>,
    BehaviorAddr<B>: Hash,
{
    inbox: LocalInbox<B, M>,
    next_event_source: EventSource,
    next_settlement_source: SettlementSource,
    admission: Arc<Admission<M::Item>>,
    control_liveness: Option<Arc<ControlSender<B::Event>>>,
    interpreter: Option<I>,
    owner_cancellation: Option<oneshot::Receiver<OwnerCancellation>>,
    publication: Option<Publication<P, BehaviorAddr<B>, ActorRef<B::Protocol>>>,
    interpretation:
        Option<InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>>,
    source: Option<SourceProgress<B::Settlements, B::SourceCustody>>,
    received_interpretation: Option<Interpretation<B::Settlements>>,
    received_source: Option<SourceCustody<B::Settlements>>,
    source_index: Option<usize>,
    acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
    retirement: Option<CapabilityRetirement<B::Event, I::Retired>>,
    retired_ingress: Option<Drained<B::Event, M::Retired>>,
    unread_owner_cancellation: Option<()>,
}

#[cfg(test)]
#[path = "../../tests/local_environment_whitebox/shutdown_admission_contract.rs"]
mod shutdown_admission_contract;
#[cfg(test)]
#[path = "../../tests/local_environment_whitebox/source_acquisition_custody.rs"]
mod source_acquisition_custody;
#[cfg(test)]
#[path = "../../tests/local_environment_whitebox/core.rs"]
mod tests;
