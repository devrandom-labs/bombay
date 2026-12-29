//! The shared entry to one entity family that its hosts and services keep.

use core::hash::Hash;
use std::sync::Arc;

use super::super::durable::BarrierPending;
use super::super::{ActivationId, EntityId, RetirementMode};
use super::{
    AdmissionFailure, EntityRetirementError, EntityRuntime, EntityStanding, LocalEntityRuntime,
    Passivation, Runtime,
};
use crate::observe::Observation;

pub(crate) struct EntityReceptionist<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    pub(super) inner: Arc<Runtime<Id, Command, Port>>,
}

impl<Id, Command, Port> Clone for EntityReceptionist<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<Id, Command, Port> EntityReceptionist<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    pub(crate) async fn admit(
        &self,
        origin: Port::Origin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<(), AdmissionFailure<Command>> {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .admit(origin, entity_id, command)
        .await
    }

    pub(crate) async fn retire_entity(
        &self,
        entity_id: &EntityId<Id>,
    ) -> Result<RetirementMode, EntityRetirementError> {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .retire_entity(entity_id)
        .await
    }

    pub(crate) fn passivate(&self, entity_id: &EntityId<Id>) -> Passivation {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .passivate(entity_id)
    }

    pub(crate) fn passivate_activation(
        &self,
        entity_id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Passivation {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .passivate_activation(entity_id, activation)
    }

    pub(crate) fn standing(&self, entity_id: &EntityId<Id>) -> EntityStanding {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .standing(entity_id)
    }

    pub(crate) async fn retired(&self, retirement: Observation<RetirementMode>) {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .retired(retirement)
        .await;
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the ordered processing barrier has no production caller since planned migration left (#1070); the entity whitebox suites settle residents through it"
        )
    )]
    pub(crate) async fn barrier(&self, entity_id: &EntityId<Id>) -> Result<(), BarrierPending> {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .barrier(entity_id)
        .await
    }
}
