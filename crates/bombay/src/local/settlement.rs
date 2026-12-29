use crate::address::MailAddr;
use crate::local::execution::{ActivationTasks, LocalRetirementRequest, OwnerCancellation};
use crate::termination::{ActorFailureAssessment, ActorRetirementReport, Termination};
use behavior::{
    ActionSettlement, BehaviorAddr, BehaviorSettlements, ClassifySettlement, CreationSettlements,
    InterpretationProgress, Never, SendSettlements, SettlementStatus, SourceCustody,
    SourceProgress,
};
use bombay_address::{Lease, Reservation};
use bombay_engine::ActionsOf;
use core::future::Future;
use core::hash::Hash;
use core::ops::ControlFlow;
use std::any::Any;
use std::time::Instant;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::task::{JoinError, coop};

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

    /// The actor offered every settlement it held and reads its mailbox next:
    /// release the tasks that waited for those settlements.
    fn release_settled(&mut self) {}

    /// Whether a continuation staged by this actor's own answer awaits its turn.
    fn has_continuation(&self) -> bool {
        false
    }

    /// Take the oldest staged continuation.
    fn pop_continuation(&mut self) -> Option<B::Event> {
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

/// Report a settled source as having admitted one more input while a
/// continuation waits, so the Driver acquires that continuation from
/// `next_source` before it publishes initialization or reads the mailbox.
pub(crate) fn admit_continuation<Settlement, Custody>(
    progress: &mut Option<SourceProgress<Settlement, Custody>>,
) {
    *progress = match progress.take() {
        Some(SourceProgress::Completed(
            SourceCustody::Exhausted(settlement) | SourceCustody::Retained(settlement),
        )) => Some(SourceProgress::Completed(SourceCustody::Admitted(
            settlement,
        ))),
        retained => retained,
    };
}

/// Give up sends their actor asked no settlement for, once a target refused them.
///
/// The interpreter already counted the failure. Holding every refused message
/// until the actor retires would grow with the life of the actor. A turn that
/// still holds a creation keeps its whole settlement.
pub(crate) fn release_refused_sends<Creations, CreationCustody, Sends, SendCustody>(
    creations: Option<&SourceProgress<Creations, CreationCustody>>,
    sends: &mut Option<SourceProgress<Sends, SendCustody>>,
) where
    Sends: ClassifySettlement,
{
    if !matches!(
        creations,
        Some(SourceProgress::Completed(SourceCustody::Exhausted(_)))
    ) {
        return;
    }
    *sends = match sends.take() {
        Some(SourceProgress::Completed(SourceCustody::Retained(refused)))
            if refused.settlement_status() == SettlementStatus::Rejected =>
        {
            Some(SourceProgress::Completed(SourceCustody::Exhausted(refused)))
        }
        kept => kept,
    };
}

/// Take a ready owner cancellation without waiting for one.
pub(crate) fn take_owner_cancellation(
    owner_cancellation: &mut Option<oneshot::Receiver<OwnerCancellation>>,
) -> Option<LocalRetirementRequest> {
    match owner_cancellation.as_mut()?.try_recv() {
        Ok(request) => {
            *owner_cancellation = None;
            Some(LocalRetirementRequest::OwnerCancellation(request))
        }
        Err(TryRecvError::Closed) => {
            *owner_cancellation = None;
            None
        }
        Err(TryRecvError::Empty) => None,
    }
}

/// Acquire the oldest staged continuation ahead of every other event source.
///
/// `None` when no continuation waits. A ready owner cancellation wins and
/// leaves the continuation owned by the interpreter, whose retirement drops
/// its later steps unrun. The continuation also stays owned across the
/// cooperative yield, so dropping this acquisition loses nothing.
pub(crate) async fn acquire_continuation<B, I>(
    interpreter: &mut I,
    owner_cancellation: &mut Option<oneshot::Receiver<OwnerCancellation>>,
) -> Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>
where
    B: BehaviorSettlements<Ph = Never>,
    I: CommitActions<B>,
{
    if !interpreter.has_continuation() {
        return None;
    }
    if let Some(request) = take_owner_cancellation(owner_cancellation) {
        return Some(ControlFlow::Break(request));
    }
    coop::consume_budget().await;
    if let Some(request) = take_owner_cancellation(owner_cancellation) {
        return Some(ControlFlow::Break(request));
    }
    interpreter
        .pop_continuation()
        .map(|event| ControlFlow::Continue(Some(event)))
}

pub(crate) enum PublicationNotice<P> {
    Unobserved,
    Notify(P),
}

pub(crate) enum Publication<P, A: Eq + Hash, Endpoint> {
    Pending {
        reservation: Reservation<A, Endpoint>,
        publication_notice: PublicationNotice<P>,
        endpoint: Endpoint,
    },
    Published(Lease<A, Endpoint>),
}

/// Next service entitlement; pending polls never advance it.
#[derive(Clone, Copy)]
pub(crate) enum EventSource {
    Mailbox,
    Local,
    Timer,
}

impl EventSource {
    pub(crate) const fn order(self) -> [Self; 3] {
        match self {
            Self::Mailbox => [Self::Mailbox, Self::Local, Self::Timer],
            Self::Local => [Self::Local, Self::Timer, Self::Mailbox],
            Self::Timer => [Self::Timer, Self::Mailbox, Self::Local],
        }
    }
}

// Settlement has its own eligibility set and must not reset ordinary service.
#[derive(Clone, Copy)]
pub(crate) enum SettlementSource {
    Control,
    Local,
}

impl SettlementSource {
    pub(crate) const fn order(self) -> [Self; 2] {
        match self {
            Self::Control => [Self::Control, Self::Local],
            Self::Local => [Self::Local, Self::Control],
        }
    }
}
