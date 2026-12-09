//! The scripted worker the supervisor witnesses put under recovery.

use crate::templates::{Inbox, Route};
use bombay::behavior::{Actions, BehaviorActed, EstablishedDelivery};

/// Which construction of a role's worker answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WorkerGeneration(pub(crate) u32);

pub(crate) enum WorkerCommand {
    Read(Route<WorkerGeneration>),
    Stop,
    Fail,
}

/// The worker's error, which takes it down the abnormal-stop branch.
#[derive(Debug, thiserror::Error)]
#[error("the worker failed on command")]
pub(crate) struct ScriptedFailure;

pub(crate) struct SupervisedWorker {
    pub(crate) generation: WorkerGeneration,
}

#[bombay::actor(
    error = ScriptedFailure,
    sends = pub(crate) { reads: Vec<EstablishedDelivery<Inbox<WorkerGeneration>>> },
)]
impl SupervisedWorker {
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
