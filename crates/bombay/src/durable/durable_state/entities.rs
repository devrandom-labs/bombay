//! Handles to a hosted [`DurableState`] family.

use core::any::type_name;
use core::fmt;
use core::num::NonZeroU32;
use std::sync::Arc;

use tokio::sync::oneshot;
use tokio::time::sleep;

use super::super::error_cause::SharedError;
use super::super::follow::process_seed;
use super::super::sharding::{LayoutRecord, ShardPlacement};
use super::super::state_table::TableRoute;
use super::super::transaction::{LeaseRefusal, RowName, TurnLeaseRequest};
use super::effect::{ErasedStateCommand, StateCommand};
use super::port::StateTablePort;
use super::turn::StateTurn;
use super::{DurableState, DurableStateError, StateCallRefusal, WriteInterrupted};
use crate::address::ApplicationAddresses;
use crate::domain::durable::RetryPolicy;
use crate::domain::placement::ShardId;
use crate::entity::durable::{Answer, DurableCall, DurableEntity, InterruptedBy, Interruption};
use crate::entity::{AdmissionFailure, Entities, Refusal};
use crate::interface::call_target;
use crate::local::reply::{ApplicationCallRefusal, CallError};
use crate::ports::identity::ProtocolName;
use crate::ports::job::PersistentClock;

/// The hosted family of one [`DurableState`].
///
/// Obtain it from [`OpenApp::durable_state`](crate::OpenApp::durable_state).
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

    pub(in crate::durable) const fn route(&self) -> &TableRoute {
        self.port.table()
    }

    pub(in crate::durable) const fn clock(&self) -> &PersistentClock {
        self.port.clock()
    }

    pub(in crate::durable) const fn placement(&self) -> &ShardPlacement {
        self.port.placement()
    }

    /// What a transaction must verify before it relies on the shards of this family.
    pub(in crate::durable) const fn layout(&self) -> Option<&LayoutRecord> {
        self.port.layout()
    }

    /// The shard group that places this family, or `None` for a local one.
    pub(in crate::durable) fn group(&self) -> Option<&ProtocolName> {
        Some(self.placement().clerk()?.group())
    }

    pub(in crate::durable) fn shard_of(&self, id: &M::Id) -> Option<ShardId> {
        self.port.shard_of(id)
    }

    pub(in crate::durable) fn row_name(&self, id: &M::Id) -> RowName {
        RowName {
            table: self.route().table().clone(),
            key: M::key(id),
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
        let command = StateTurn::Command(ErasedStateCommand::new(command, decided));
        let end = self.take_turn(command).await?;
        match end {
            TurnEnd::Finished => {}
            TurnEnd::Busy(_) => return Err(not_run(StateCallRefusal::Busy)),
        }
        // The command handed over its reply before its write was confirmed.
        replied
            .await
            .map_err(|lost| DurableStateError::Uncertain(SharedError::new(lost)))
    }

    /// Send `turn` to the entity's resident and wait until it is over.
    async fn take_turn(
        &self,
        turn: StateTurn<M>,
    ) -> Result<TurnEnd<M>, DurableStateError<M::Error>> {
        let entity = self.family.entities.entity(self.id.clone());
        let answer = call_target(&self.family.allocations, &entity, |reply| {
            DurableCall::new(turn, reply)
        })
        .await;
        match answer {
            Ok(Answer::Outcome(outcome)) => outcome.map(|()| TurnEnd::Finished),
            Ok(Answer::Busy(turn)) => Ok(TurnEnd::Busy(turn)),
            Ok(Answer::Interrupted(Interruption::BeforeSubmission(cause))) => {
                Err(not_run(StateCallRefusal::Interrupted(cause)))
            }
            Ok(Answer::Interrupted(Interruption::Uncertain(cause))) => Err(may_have_written(cause)),
            Err(CallError::Refused(ApplicationCallRefusal::Allocation { cause, .. })) => {
                Err(not_run(StateCallRefusal::Allocation(cause)))
            }
            Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) => {
                Err(refused_admission(&refusal))
            }
            Err(CallError::Declined) => Err(not_run(StateCallRefusal::Declined)),
            Err(CallError::Uncertain(never)) => match never {},
        }
    }

    /// Lend the entity's next turn to the transaction that made `request`, and return when
    /// it was given back.
    pub(in crate::durable) async fn lend_turn(
        &self,
        request: TurnLeaseRequest,
    ) -> Result<(), LeaseRefusal> {
        let policy = RetryPolicy::contention();
        let seed = process_seed();
        let mut tries = NonZeroU32::MIN;
        let mut turn = StateTurn::Lease(request);
        loop {
            let end = self.take_turn(turn).await.map_err(lease_refusal)?;
            match end {
                TurnEnd::Finished => return Ok(()),
                // The transaction bounds the wait and drops this call when it gives up.
                TurnEnd::Busy(again) => turn = again,
            }
            sleep(policy.delay(seed, tries)).await;
            tries = tries.checked_add(1).unwrap_or(tries);
        }
    }

    /// The state as every command so far left it, from the memory of the node that serves
    /// the entity.
    ///
    /// It waits for commands in progress. In a clustered family it reads no storage while
    /// the shard's lease window is open; past it, it first confirms the lease in the store.
    /// Another node than the one that serves the entity refuses it.
    ///
    /// # Errors
    /// Any [`DurableStateError`] of a read, or [`DurableStateError::Shard`].
    pub async fn read_linearizable(&self) -> Result<Option<Arc<M>>, DurableStateError<M::Error>> {
        let (reply, state) = oneshot::channel();
        let end = self.take_turn(StateTurn::Read(reply)).await?;
        match end {
            TurnEnd::Finished => {}
            TurnEnd::Busy(_) => return Err(not_run(StateCallRefusal::Busy)),
        }
        state
            .await
            .map_err(|_unanswered| not_run(StateCallRefusal::Declined))
    }

    pub(super) const fn family(&self) -> &StateEntities<M> {
        &self.family
    }

    pub(super) const fn id(&self) -> &M::Id {
        &self.id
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

/// How a turn that did not fail ended.
enum TurnEnd<M: DurableState> {
    Finished,
    /// The resident did not take the turn.
    Busy(StateTurn<M>),
}

fn lease_refusal<E: core::error::Error + Send + Sync + 'static>(
    error: DurableStateError<E>,
) -> LeaseRefusal {
    match error {
        DurableStateError::Shard(refusal) => LeaseRefusal::Shard(refusal),
        DurableStateError::NotApplied(cause) => LeaseRefusal::NotApplied(cause),
        DurableStateError::Stopped => LeaseRefusal::Stopped,
        failed => LeaseRefusal::Failed(SharedError::new(failed)),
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
