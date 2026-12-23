//! Cloneable family handle over one hosted `#[mnesis::aggregate]` (`B1`).

use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;

use mnesis_store::JsonCodec;
use mnesis_store::inbox::PolicyInbox;

use crate::address::ApplicationAddresses;
use crate::entity::{
    Entities as RawEntities, EntityId, EntityRetirementError, Passivation, RetirementMode,
};

use super::aggregate::{EntityRef, Hosting, ReadOnly, ReadWrite};
use super::mnesis_port::{IdOf, Mnesis};
use super::placement::Assignments;
use super::replay::{NoSnapshots, SnapshotPolicy};
use super::{EventCodec, Hosted};

/// Cloneable typed authority over the Entity family of hosted aggregate `A` (`B1`).
///
/// Mirrors [`KeyedPoolRef`](crate::KeyedPoolRef) for durable aggregates: pass an
/// `Entities<A, ..>` handle into sibling actors via [`App::actor_with`](crate::App::actor_with)
/// or obtain one after startup via [`RunningApp::entities`](crate::RunningApp::entities).
///
/// Every [`Self::get`] lookup projects a typed [`EntityRef`] whose commands
/// serialize per entity ID and execute concurrently across distinct IDs.
///
/// `Access` is [`ReadWrite`] or [`ReadOnly`], and every [`EntityRef`] it projects
/// has the same access. [`Self::read_only`] gives up command and lifecycle
/// authority; nothing gives it back.
#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
pub struct Entities<
    A,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Snap = NoSnapshots,
    Access = ReadWrite,
> where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    family: RawEntities<Hosting<Backend, A, Codec, Authority, Snap>>,
    port: Mnesis<Backend, A, Codec, Authority, Snap>,
    allocations: ApplicationAddresses,
    access: PhantomData<fn() -> Access>,
}

/// An [`Entities`] family that can only observe its Entities.
pub type ReadOnlyEntities<
    A,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Snap = NoSnapshots,
> = Entities<A, Backend, Codec, Authority, Snap, ReadOnly>;

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access>
    Entities<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(crate) const fn new(
        family: RawEntities<Hosting<Backend, A, Codec, Authority, Snap>>,
        port: Mnesis<Backend, A, Codec, Authority, Snap>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            family,
            port,
            allocations,
            access: PhantomData,
        }
    }

    /// Obtain the typed [`EntityRef`] for `id`.
    #[must_use]
    pub fn get(
        &self,
        id: impl Into<A::Id>,
    ) -> EntityRef<A, Backend, Codec, Authority, Snap, Access> {
        EntityRef::new(
            self.family.clone(),
            self.port.clone(),
            EntityId::new(id.into()),
            self.allocations.clone(),
        )
    }

    /// This family without command or lifecycle authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyEntities<A, Backend, Codec, Authority, Snap> {
        Entities::new(
            self.family.clone(),
            self.port.clone(),
            self.allocations.clone(),
        )
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap> Entities<A, Backend, Codec, Authority, Snap, ReadWrite>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    /// Request idle passivation of the Entity actor at `id`.
    #[must_use]
    pub fn passivate(&self, id: &A::Id) -> Passivation {
        self.family.passivate(id)
    }

    /// Retire the Entity actor at `id` now and await its retirement completion.
    ///
    /// # Errors
    /// Returns [`EntityRetirementError`] if the directory refuses retirement.
    pub async fn retire(&self, id: &A::Id) -> Result<RetirementMode, EntityRetirementError> {
        self.family.retire_entity(id).await
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access> Clone
    for Entities<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    fn clone(&self) -> Self {
        Self {
            family: self.family.clone(),
            port: self.port.clone(),
            allocations: self.allocations.clone(),
            access: PhantomData,
        }
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access> fmt::Debug
    for Entities<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Entities")
            .field("aggregate", &core::any::type_name::<A>())
            .finish_non_exhaustive()
    }
}
