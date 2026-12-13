use super::*;

impl<E, Descendants> CapabilityRetirement<E, Descendants> {
    pub(crate) fn without_activations(descendants: Descendants) -> Self {
        Self {
            activation_tasks: ActivationTasks::new(),
            descendants,
            operation_failures: ActorFailureAssessment::Incomplete,
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
            terminal_report: None,
            retirement_failures: Vec::new(),
        }
    }
}

impl<B, Inner, Activation, Preparation> CommitActions<B>
    for ActionInterpreter<(
        Option<Inner>,
        Activation,
        Preparation,
        Option<CapabilityRetirement<B::Event, Inner::Descendants>>,
    )>
where
    Inner: RetireCapabilities<Event = B::Event> + TerminalReportTransaction + Send,
    Inner::Descendants: Send,
    Activation: Send,
    Preparation: Send,
    B::Event: Send,
    B: BehaviorSettlements<
            Ph = Never,
            Settlements = InterpretedActionSettlement<B>,
            InterpretationCustody = <ActionsOf<B> as ActionSettlements>::InterpretationCustody,
            SourceCustody = <ActionsOf<B> as ActionSettlements>::SourceCustody,
        >,
    B::InterpretationCustody: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::SourceCustody: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::InterpretationCustody: Send,
    <B::Sends as SendSettlements>::InterpretationCustody: Send,
    BehaviorAddr<B>: Send,
    B::Birth: InterpretCreations<BehaviorAddr<B>, Self, B::Event, behavior::Here>,
    <B::Birth as behavior::BirthMode>::Child: Send,
    <B::Birth as CreationSettlements<BehaviorAddr<B>>>::Settlements: SourceSettlementCustody<
            Self,
            B::Event,
            Custody = <B::Birth as CreationSettlements<BehaviorAddr<B>>>::SourceCustody,
        > + Send,
    <B::Sends as SendSettlements>::Settlements: SourceSettlementCustody<
            Self,
            B::Event,
            Custody = <B::Sends as SendSettlements>::SourceCustody,
        > + Send,
    B::Sends: InterpretSends<Self, B::Event, behavior::Here> + Send,
    ActionSettlementOf<B>:
        SourceSettlementCustody<Self, B::Event, Custody = B::SourceCustody> + Send,
{
    type Retired = (Inner::Descendants, (Activation, Preparation));

    async fn commit(
        &mut self,
        progress: &mut Option<
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, ActionSettlementOf<B>>,
        >,
    ) {
        let become_ = match progress.as_ref() {
            Some(InterpretationProgress::Original(actions)) => &actions.become_,
            Some(InterpretationProgress::Interpreting((_, become_))) => become_,
            Some(InterpretationProgress::Completed(_)) | None => return,
        };
        let terminal_disposition = match become_ {
            Step::Continue => TerminalReportDisposition::Discard,
            Step::Goto(never) => match *never {},
            Step::Stop(_) => TerminalReportDisposition::Retain,
        };
        ActionsOf::<B>::interpret::<_, B::Event, behavior::Here>(progress, self).await;
        self.capabilities_mut()
            .finish_terminal_reports(terminal_disposition);
    }

    async fn offer_next(
        &mut self,
        progress: &mut Option<SourceProgress<ActionSettlementOf<B>, B::SourceCustody>>,
    ) {
        <ActionSettlementOf<B> as SourceSettlementCustody<Self, B::Event>>::prepare_source(
            progress,
        );
        if let Some(SourceProgress::Offering(custody)) = progress {
            <ActionSettlementOf<B> as SourceSettlementCustody<Self, B::Event>>::offer_next_to_source(custody, self).await;
        }
        <ActionSettlementOf<B> as SourceSettlementCustody<Self, B::Event>>::finish_source(progress);
    }

    async fn next_local_event(&mut self) -> Result<B::Event, JoinError> {
        self.capabilities_mut().next_local_event().await
    }
    fn next_deadline(&mut self) -> Option<Instant> {
        self.capabilities_mut().next_deadline()
    }
    fn pop_due(&mut self, now: Instant) -> Option<B::Event> {
        self.capabilities_mut().pop_due(now)
    }
    async fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<
            CapabilityRetirement<B::Event, (Inner::Descendants, (Activation, Preparation))>,
        >,
    ) {
        let Some(owner) = interpreter.as_mut() else {
            return;
        };
        RetireCapabilities::receive_retirement(&mut owner.capabilities, received).await;
        if owner.capabilities.is_none() && received.is_some() {
            drop(interpreter.take());
        }
    }
}
