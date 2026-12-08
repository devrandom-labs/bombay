//! Bind protected durable routes to an exact installed family and Entity.

#[cfg(feature = "remote")]
use behavior::Protocol;
use std::sync::Arc;

use mnesis_store::inbox::PolicyInbox;

use crate::domain::placement::PlacementScope;
#[cfg(feature = "remote")]
use crate::entity::EntityFamilyAt;
use crate::entity::durable::{DurableDescriptor, DurableScope, DurableTarget};
use crate::entity::{Entities, EntityDefinition, EntityId};
#[cfg(feature = "remote")]
use crate::interface::ApplicationHandle;
use crate::ports::identity::ProtocolName;
#[cfg(feature = "remote")]
use crate::remote_adapter::{BindDurable, DurableRoute};
use crate::topology::Hosts;

use super::mnesis_port::IdOf;
use super::placement::Assignments;
use super::{DurableEntity, DurableProtocol, Mnesis, Model, ScopeError};

type FamilyEntity<Backend, Family, Authority, Spaces, const EXTRA: usize> =
    DurableEntity<Mnesis<Backend, Family, Authority, EXTRA>, Spaces>;
type Target<Backend, Family, Authority, Spaces, const EXTRA: usize> =
    DurableTarget<FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>>;

impl DurableScope {
    pub(super) fn check<ProviderError>(
        &self,
        placement: &PlacementScope,
        family: &ProtocolName,
        entity: &[u8],
    ) -> Result<(), ScopeError<ProviderError>> {
        if &self.family != family {
            return Err(ScopeError::DifferentFamily);
        }
        if self.entity.as_ref() != entity {
            return Err(ScopeError::DifferentEntity);
        }
        if &self.placement != placement {
            return Err(ScopeError::Changed {
                expected: Box::new(self.placement.clone()),
                observed: Box::new(placement.clone()),
            });
        }
        Ok(())
    }
}

impl<Backend, Family, Authority, const EXTRA: usize> Mnesis<Backend, Family, Authority, EXTRA>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
{
    /// Select the exact family, canonical ID and scoped actor for a cold route.
    ///
    /// # Errors
    /// Returns the typed refusal to configure this actor's stable route.
    pub fn describe_target(
        &self,
        id: IdOf<Family, EXTRA>,
    ) -> Result<DurableDescriptor<Self>, ScopeError<Authority::Error>> {
        let id = EntityId::new(id);
        let scope = self.target_scope(&id)?;
        Ok(DurableDescriptor {
            port: self.clone(),
            id,
            scope,
        })
    }
}

impl<Backend, Family, Authority, Spaces, const EXTRA: usize>
    Entities<FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
    Spaces:
        Hosts<DurableProtocol<Mnesis<Backend, Family, Authority, EXTRA>>> + Send + Sync + 'static,
    FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>:
        EntityDefinition<Id = IdOf<Family, EXTRA>>,
{
    /// Select the installed family's exact protected Entity and route.
    ///
    /// # Errors
    /// Returns the typed refusal to resolve the configured actor.
    pub fn target(
        &self,
        id: IdOf<Family, EXTRA>,
    ) -> Result<Target<Backend, Family, Authority, Spaces, EXTRA>, ScopeError<Authority::Error>>
    {
        let id = EntityId::new(id);
        let scope = self.definition().port().target_scope(&id)?;
        Ok(DurableTarget {
            entity: self.entity(id.into_inner()),
            scope: Arc::new(scope),
        })
    }

    /// Bind a cold route to the exact installed family, and recheck its configured scope.
    ///
    /// # Errors
    /// Returns the family mismatch or the changed or unresolvable actor scope.
    pub fn bind_target(
        &self,
        descriptor: &DurableDescriptor<Mnesis<Backend, Family, Authority, EXTRA>>,
    ) -> Result<Target<Backend, Family, Authority, Spaces, EXTRA>, ScopeError<Authority::Error>>
    {
        if !self.definition().port().same_family(&descriptor.port) {
            return Err(ScopeError::DifferentFamily);
        }
        let target = self.target(descriptor.id.get().clone())?;
        descriptor.scope.check(
            &target.scope.placement,
            &target.scope.family,
            &target.scope.entity,
        )?;
        Ok(target)
    }
}

#[cfg(feature = "remote")]
impl<Families, Role, Position, Backend, Family, Authority, Spaces, const EXTRA: usize>
    BindDurable<Families>
    for DurableRoute<Role, Position, Mnesis<Backend, Family, Authority, EXTRA>>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
    Spaces:
        Hosts<DurableProtocol<Mnesis<Backend, Family, Authority, EXTRA>>> + Send + Sync + 'static,
    Families: EntityFamilyAt<
            Role,
            Position,
            Definition = FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>,
        >,
    FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>:
        EntityDefinition<Id = IdOf<Family, EXTRA>>,
    Role: Clone,
{
    type Definition = FamilyEntity<Backend, Family, Authority, Spaces, EXTRA>;
    type Error = ScopeError<Authority::Error>;

    fn bind<Root: Protocol, Event>(
        &self,
        application: &ApplicationHandle<Root, Event, Families>,
    ) -> Result<DurableTarget<Self::Definition>, Self::Error> {
        application
            .entities(self.role().clone())
            .bind_target(self.descriptor())
    }
}
