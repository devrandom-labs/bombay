//! The scripted worker the supervisor witnesses put under recovery.

use crate::templates::{Inbox, Route};
use bombay::RetirementOutcome;
use bombay::behavior::{
    Actions, BehaviorActed, BehaviorSettlements, EstablishedDelivery, Never, Protocol,
};
use bombay::prelude::{ActorRetirement, Completion, MailAddr};
use bombay::worker::StartupPlan;
use tokio::sync::oneshot;

/// Which construction of a role's worker answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WorkerGeneration(pub(crate) u32);

pub(crate) enum WorkerCommand {
    Read(Route<WorkerGeneration>),
    #[allow(
        dead_code,
        reason = "integration tests compile their shared support independently"
    )]
    Stop,
    Fail,
}

/// The worker's error, which takes it down the abnormal-stop branch.
#[derive(Debug, thiserror::Error)]
#[error("the worker failed on command")]
pub(crate) struct ScriptedFailure;

/// What the worker's own `init` does.
#[derive(Clone, Copy)]
pub(crate) enum Initialization {
    Succeeds,
    Fails,
}

/// What the worker's startup plan does.
pub(crate) enum Activation {
    Ready,
    Rejected,
    Held(HeldActivation),
}

/// A startup plan that announces itself and waits for the test's decision.
pub(crate) struct HeldActivation {
    pub(crate) reached: oneshot::Sender<()>,
    pub(crate) decision: oneshot::Receiver<ActivationDecision>,
}

pub(crate) enum ActivationDecision {
    Ready,
}

#[derive(Debug, thiserror::Error)]
#[error("the startup plan rejected the worker")]
pub(crate) struct ActivationRejected;

impl StartupPlan for Activation {
    type Ready = ();
    type Rejection = ActivationRejected;

    async fn start(self) -> Result<(), ActivationRejected> {
        match self {
            Self::Ready => Ok(()),
            Self::Rejected => Err(ActivationRejected),
            Self::Held(held) => {
                held.reached
                    .send(())
                    .expect("the test awaits the held activation");
                let ActivationDecision::Ready = held
                    .decision
                    .await
                    .expect("the test releases the activation");
                Ok(())
            }
        }
    }
}

pub(crate) struct SupervisedWorker {
    pub(crate) generation: WorkerGeneration,
    pub(crate) initialization: Initialization,
}

#[bombay::actor(
    error = ScriptedFailure,
    sends = pub(crate) { reads: Vec<EstablishedDelivery<Inbox<WorkerGeneration>>> },
)]
impl SupervisedWorker {
    fn init(&mut self) -> BehaviorActed<Self> {
        match self.initialization {
            Initialization::Succeeds => Ok(Actions::cont()),
            Initialization::Fails => Err(ScriptedFailure),
        }
    }

    fn receive(&mut self, message: WorkerCommand) -> BehaviorActed<Self> {
        match message {
            WorkerCommand::Read(reply) => {
                Ok(Actions::cont().send_reads(EstablishedDelivery::new(reply, self.generation)))
            }
            WorkerCommand::Stop => Ok(Actions::stop()),
            WorkerCommand::Fail => Err(ScriptedFailure),
        }
    }
}

/// A held activation and the two ends the test keeps.
pub(crate) struct Held {
    pub(crate) activation: Activation,
    pub(crate) reached: oneshot::Receiver<()>,
    pub(crate) decision: oneshot::Sender<ActivationDecision>,
}

pub(crate) fn held() -> Held {
    let (reached_sender, reached) = oneshot::channel();
    let (decision, decision_receiver) = oneshot::channel();
    Held {
        activation: Activation::Held(HeldActivation {
            reached: reached_sender,
            decision: decision_receiver,
        }),
        reached,
        decision,
    }
}

/// How one retained actor ended. Owner cancellation is not an accepted ending.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Ending {
    Stopped,
    Failed,
}

pub(crate) fn ending<Behaving, Descendant, Failures>(
    retirement: &ActorRetirement<Behaving, Descendant, Failures>,
) -> Ending
where
    Behaving: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    let ActorRetirement::Retained { custody, outcome } = retirement else {
        panic!("every actor returns its custody");
    };
    assert!(custody.capability_failures.is_empty());
    assert!(custody.unread_owner_cancellation.is_none());
    match outcome {
        RetirementOutcome::Completed {
            completion: Completion::Stopped,
            ..
        } => Ending::Stopped,
        RetirementOutcome::BehaviorFailed { .. } => Ending::Failed,
        _ => panic!("every actor stops or fails by its own transition"),
    }
}
