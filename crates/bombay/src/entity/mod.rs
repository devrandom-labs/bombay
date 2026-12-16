//! Stable typed identity, on-demand activation, and exact-incarnation lifecycle.
//!
//! Entity routing belongs to Bombay's actor layer. A logical [`EntityId`]
//! remains stable while its actor incarnation can activate, drain, retire, and
//! later be replaced. The directory preserves command ownership, admits one
//! activation attempt for concurrent first commands, and rejects stale
//! generation facts.

use core::fmt;
use core::hash::Hash;

#[cfg(feature = "durable")]
mod bombay;
mod directory;
#[cfg(feature = "durable")]
pub(crate) mod durable;
#[cfg(feature = "durable")]
mod family;
mod lifecycle;
pub mod placement;
mod retirement;
mod runtime;
mod task_group;

#[cfg(feature = "durable")]
pub(crate) use bombay::EntityHost;
#[cfg(feature = "durable")]
pub(crate) use bombay::EntityWork;
#[cfg(feature = "durable")]
pub(crate) use bombay::HostIdentity;
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
pub(crate) use bombay::Scans;
pub use directory::{
    DirectoryConfig, DirectoryConfigError, DirectoryError, EffectInterpreter, InstalledDispatch,
    InstalledSlotDecision, LocalDirectory,
};
#[cfg(feature = "durable")]
pub(crate) use family::HydrationTiming;
#[cfg(feature = "durable")]
pub(crate) use family::{Entities, EntityDefinition, EntityRef, InstalledEntityFamily};
#[cfg(feature = "durable")]
pub use family::{
    EntityActivationError, EntityCapacity, EntityCapacityError, EntityMetrics,
    EntityRetirementFailure,
};
pub(crate) use lifecycle::SlotEffect;
pub use lifecycle::{
    ActivationId, DispatchId, DrainFailure, DrainStage, EntitySlot, FailedDelivery, LifecycleEdge,
    LifecyclePhase, Refusal, RetirementMode, SlotEvent, TransitionEvidence,
};
pub use placement::{
    GrantDisposition, GrantGatedActivationError, GrantGatedEndpoint, GrantGatedEntityRuntime,
    GrantGatedLease, GrantGatedRetirementFailure, NoopPlacementObserver, OwnershipEnforcement,
    PlacementActivationObserver, PlacementScopeResolver, VolatileFailover, VolatileStateSource,
};
pub use retirement::{
    EntityShutdown, EntityShutdownDisposition, FailedRetirement, UnsettledEntity,
};
#[cfg(feature = "durable")]
pub use retirement::{FamilyRetirement, FamilyRetirementParts};
pub use runtime::{
    Activated, AdmissionFailure, BarrierPending, EntityRetirementError, EntityRuntime,
    FenceFailure, LocalEntityRuntime, Passivation, Revocation,
};

/// A stable, typed identifier for a logical entity.
///
/// The identifier is independent of any particular actor address or
/// incarnation. Its inner domain value determines equality, ordering, and
/// hashing.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityId<T>(T);

impl<T> EntityId<T> {
    /// Wrap a domain identifier as an entity identifier.
    pub const fn new(value: T) -> Self {
        Self(value)
    }

    /// Borrow the domain identifier.
    pub const fn get(&self) -> &T {
        &self.0
    }

    /// Return the wrapped domain identifier.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for EntityId<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("EntityId").field(&self.0).finish()
    }
}

impl<T: fmt::Display> fmt::Display for EntityId<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(test)]
mod tests {
    use crate::entity::EntityId;

    #[test]
    fn entity_id_preserves_domain_identity() {
        let id = EntityId::new(42_u64);

        assert_eq!(id.get(), &42);
        assert_eq!(id.to_string(), "42");
        assert_eq!(format!("{id:?}"), "EntityId(42)");
        let recovered_id = id.into_inner();
        assert_eq!(recovered_id, 42);
    }
}
