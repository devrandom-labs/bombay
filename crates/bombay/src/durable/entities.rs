//! Cloneable family handle over one hosted `#[mnesis::aggregate]` (`B1`).

use core::fmt;
use core::marker::PhantomData;

use crate::entity::{EntityId, EntityRetirementError, Passivation, RetirementMode};

use super::Hosted;
use super::aggregate::{EntityRef, ReadOnly, ReadWrite};
use super::family_port::FamilyHandle;

/// Cloneable typed authority over the Entity family of hosted aggregate `A` (`B1`).
///
/// Mirrors [`KeyedPoolRef`](crate::KeyedPoolRef) for durable aggregates: pass an
/// `Entities<A>` handle into sibling actors via [`App::actor_with`](crate::App::actor_with)
/// or obtain one after startup via [`RunningApp::entities`](crate::RunningApp::entities).
///
/// Every [`Self::get`] lookup projects a typed [`EntityRef`] whose commands
/// serialize per entity ID and execute concurrently across distinct IDs.
///
/// `Access` is [`ReadWrite`] or [`ReadOnly`], and every [`EntityRef`] it projects
/// has the same access. [`Self::read_only`] gives up command and lifecycle
/// authority; nothing gives it back.
///
/// The handle names only the aggregate: its store backend, event codec, writer
/// authority and snapshot policy stay inside the application, so actors, library
/// crates and [`AppSubsystem`](crate::AppSubsystem)s can hold an `Entities<A>`
/// without naming any of them.
pub struct Entities<A: Hosted, Access = ReadWrite> {
    family: FamilyHandle<A>,
    access: PhantomData<fn() -> Access>,
}

/// An [`Entities`] family that can only observe its Entities.
pub type ReadOnlyEntities<A> = Entities<A, ReadOnly>;

impl<A: Hosted, Access> Entities<A, Access> {
    pub(crate) const fn new(family: FamilyHandle<A>) -> Self {
        Self {
            family,
            access: PhantomData,
        }
    }

    /// Obtain the typed [`EntityRef`] for `id`.
    #[must_use]
    pub fn get(&self, id: impl Into<A::Id>) -> EntityRef<A, Access> {
        EntityRef::new(self.family.clone(), EntityId::new(id.into()))
    }

    /// This family without command or lifecycle authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyEntities<A> {
        Entities::new(self.family.clone())
    }
}

impl<A: Hosted> Entities<A, ReadWrite> {
    /// Request idle passivation of the Entity actor at `id`.
    #[must_use]
    pub fn passivate(&self, id: &A::Id) -> Passivation {
        self.family.dispatch().passivate(id)
    }

    /// Retire the Entity actor at `id` now and await its retirement completion.
    ///
    /// # Errors
    /// Returns [`EntityRetirementError`] if the directory refuses retirement.
    pub async fn retire(&self, id: &A::Id) -> Result<RetirementMode, EntityRetirementError> {
        self.family.dispatch().retire(id).await
    }

    /// Retire any active resident other than `keep`, returning whether one retired.
    pub(crate) async fn retire_any_except(&self, keep: &A::Id) -> bool {
        self.family.dispatch().retire_any_except(keep).await
    }
}

impl<A: Hosted, Access> Clone for Entities<A, Access> {
    fn clone(&self) -> Self {
        Self {
            family: self.family.clone(),
            access: PhantomData,
        }
    }
}

impl<A: Hosted, Access> fmt::Debug for Entities<A, Access> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Entities")
            .field("aggregate", &core::any::type_name::<A>())
            .finish_non_exhaustive()
    }
}
