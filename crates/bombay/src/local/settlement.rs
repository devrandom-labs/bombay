use crate::address::MailAddr;
use crate::local::execution::ActivationTasks;
use crate::termination::{ActorFailureAssessment, ActorRetirementReport, Termination};
use behavior::{
    ActionSettlement, BehaviorAddr, BehaviorSettlements, CreationSettlements,
    InterpretationProgress, Never, SendSettlements, SourceProgress,
};
use bombay_engine::ActionsOf;
use core::future::Future;
use std::any::Any;
use std::time::Instant;
use tokio::task::JoinError;

/// Commits one complete action value for the concrete local actor.
///
/// Product traversal and concrete runtime services remain behind this private
/// seam. It is not an application extension API.
pub(crate) trait CommitActions<B: BehaviorSettlements<Ph = Never>> {
    type Retired;

    /// Ensure actor-owned interpreters are ready before reservation or binding ACK.
    /// Fully constructed interpreters already satisfy this operation.
    fn initialize(&mut self) {}

    fn commit(
        &mut self,
        interpretation: &mut Option<
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, ActionSettlementOf<B>>,
        >,
    ) -> impl Future<Output = ()> + Send;

    #[cfg(feature = "durable")]
    fn commit_retirement(&self) -> Option<()> {
        None
    }

    fn offer_next(
        &mut self,
        source: &mut Option<SourceProgress<ActionSettlementOf<B>, B::SourceCustody>>,
    ) -> impl Future<Output = ()> + Send;

    fn next_local_event(&mut self) -> impl Future<Output = Result<B::Event, JoinError>> + Send;

    fn next_deadline(&mut self) -> Option<Instant> {
        None
    }

    fn pop_due(&mut self, _now: Instant) -> Option<B::Event> {
        None
    }

    /// Receive actual capability/task/child custody outside the disposable retirement work.
    fn receive_retirement(
        interpreter: &mut Option<Self>,
        received: &mut Option<CapabilityRetirement<B::Event, Self::Retired>>,
    ) -> impl Future<Output = ()> + Send
    where
        Self: Sized + Send,
        B::Event: Send,
        Self::Retired: Send;
}

/// Exact actor-local capability output transferred into environment retirement.
pub(crate) struct CapabilityRetirement<E, Descendants> {
    pub(crate) activation_tasks: ActivationTasks<E>,
    pub(crate) descendants: Descendants,
    pub(crate) operation_failures: ActorFailureAssessment,
    pub(crate) descendant_report: ActorRetirementReport,
    pub(crate) terminal_report: Option<Result<(), Termination<MailAddr>>>,
    pub(crate) retirement_failures: Vec<Box<dyn Any + Send>>,
}

pub(crate) type ActionSettlementOf<B> = <B as BehaviorSettlements>::Settlements;

pub(crate) type InterpretedActionSettlement<B> = ActionSettlement<
    <<B as behavior::Behavior>::Birth as CreationSettlements<BehaviorAddr<B>>>::Settlements,
    <<B as behavior::Behavior>::Sends as SendSettlements>::Settlements,
    Never,
>;
