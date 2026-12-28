//! Handles to a hosted [`DurableState`] family.

use core::any::type_name;
use core::fmt;

use tokio::sync::oneshot;

use super::super::error_cause::SharedError;
use super::effect::{ErasedStateCommand, StateCommand};
use super::port::StateTablePort;
use super::{DurableState, DurableStateError, StateCallRefusal, WriteInterrupted};
use crate::address::ApplicationAddresses;
use crate::entity::durable::{Answer, DurableCall, DurableEntity, InterruptedBy, Interruption};
use crate::entity::{AdmissionFailure, Entities, Refusal};
use crate::interface::call_target;
use crate::local::reply::{ApplicationCallRefusal, CallError};

/// The hosted family of one [`DurableState`].
///
/// Obtain it from [`RunningApp::durable_state`](crate::RunningApp::durable_state).
pub struct StateEntities<M: DurableState> {
    entities: Entities<DurableEntity<StateTablePort<M>>>,
    port: StateTablePort<M>,
    allocations: ApplicationAddresses,
}

impl<M: DurableState> StateEntities<M> {
    /// `port` is the one `entities` was built with; reads use it without a resident.
    pub(crate) const fn new(
        entities: Entities<DurableEntity<StateTablePort<M>>>,
        port: StateTablePort<M>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            entities,
            port,
            allocations,
        }
    }

    /// The entity `id`. It is not activated until a command is sent.
    #[must_use]
    pub fn get(&self, id: impl Into<M::Id>) -> StateEntityRef<M> {
        StateEntityRef {
            family: self.clone(),
            id: id.into(),
        }
    }
}

impl<M: DurableState> Clone for StateEntities<M> {
    fn clone(&self) -> Self {
        Self {
            entities: self.entities.clone(),
            port: self.port.clone(),
            allocations: self.allocations.clone(),
        }
    }
}

impl<M: DurableState> fmt::Debug for StateEntities<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateEntities")
            .field("state", &type_name::<M>())
            .finish_non_exhaustive()
    }
}

/// One entity of a [`DurableState`] family.
pub struct StateEntityRef<M: DurableState> {
    family: StateEntities<M>,
    id: M::Id,
}

impl<M: DurableState> StateEntityRef<M> {
    /// Run `command` and return its reply once its write is confirmed.
    ///
    /// Commands to one entity run one after another. A command is not deduplicated: sent
    /// again, it runs again.
    ///
    /// # Errors
    /// Only after [`DurableStateError::Uncertain`] may the command have written.
    pub async fn ask<Command: StateCommand<M>>(
        &self,
        command: Command,
    ) -> Result<Command::Reply, DurableStateError<M::Error>> {
        let (decided, replied) = oneshot::channel();
        let request = ErasedStateCommand::new(command, decided);
        let entity = self.family.entities.entity(self.id.clone());
        let answer = call_target(&self.family.allocations, &entity, |reply| {
            DurableCall::new(request, reply)
        })
        .await;
        match answer {
            Ok(Answer::Outcome(outcome)) => outcome?,
            Ok(Answer::Busy(_)) => return Err(not_run(StateCallRefusal::Busy)),
            Ok(Answer::Interrupted(Interruption::BeforeSubmission(cause))) => {
                return Err(not_run(StateCallRefusal::Interrupted(cause)));
            }
            Ok(Answer::Interrupted(Interruption::Uncertain(cause))) => {
                return Err(may_have_written(cause));
            }
            Err(CallError::Refused(ApplicationCallRefusal::Allocation { cause, .. })) => {
                return Err(not_run(StateCallRefusal::Allocation(cause)));
            }
            Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) => {
                return Err(refused_admission(&refusal));
            }
            Err(CallError::Declined) => return Err(not_run(StateCallRefusal::Declined)),
            Err(CallError::Uncertain(never)) => match never {},
        }
        // The command handed over its reply before its write was confirmed.
        replied
            .await
            .map_err(|lost| DurableStateError::Uncertain(SharedError::new(lost)))
    }

    /// The state as of the last committed write, or `None` when there is none or it has
    /// expired. It activates no resident.
    ///
    /// # Errors
    /// Any [`DurableStateError`] of a read.
    pub async fn read(&self) -> Result<Option<M>, DurableStateError<M::Error>> {
        self.family.port.read(&M::key(&self.id)).await
    }
}

fn not_run<E: core::error::Error + 'static>(refusal: StateCallRefusal) -> DurableStateError<E> {
    DurableStateError::NotRun(refusal)
}

fn may_have_written<E: core::error::Error + 'static>(cause: InterruptedBy) -> DurableStateError<E> {
    DurableStateError::Uncertain(SharedError::new(WriteInterrupted(cause)))
}

fn refused_admission<E, Command>(refusal: &AdmissionFailure<Command>) -> DurableStateError<E>
where
    E: core::error::Error + 'static,
{
    match refusal {
        AdmissionFailure::Refused {
            reason: Refusal::Shutdown,
            ..
        } => DurableStateError::Stopped,
        AdmissionFailure::Refused { reason, .. } => not_run(StateCallRefusal::Refused(*reason)),
        AdmissionFailure::ActivationIdsExhausted(_) => {
            not_run(StateCallRefusal::ActivationIdsExhausted)
        }
        AdmissionFailure::DispatchIdsExhausted(_) => {
            not_run(StateCallRefusal::DispatchIdsExhausted)
        }
        AdmissionFailure::Abandoned => may_have_written(InterruptedBy::TaskLost),
    }
}

impl<M: DurableState> Clone for StateEntityRef<M> {
    fn clone(&self) -> Self {
        Self {
            family: self.family.clone(),
            id: self.id.clone(),
        }
    }
}

impl<M: DurableState> fmt::Debug for StateEntityRef<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateEntityRef")
            .field("state", &type_name::<M>())
            .finish_non_exhaustive()
    }
}
