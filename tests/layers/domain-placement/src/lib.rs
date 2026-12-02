//! Compile the placement domain state machines independently of runtime I/O and adapters.

#[allow(
    unused_imports,
    reason = "provides crate::domain::{auth,durable} sibling paths consumed by placement in #482"
)]
pub(crate) mod domain {
    pub(crate) use bombay_domain_auth as auth;
    pub(crate) use bombay_domain_durable as durable;
}

#[path = "../../../../crates/bombay/src/domain/placement/mod.rs"]
mod placement;

#[allow(
    unused_imports,
    reason = "re-exports placement items for standalone tests and mutation checks in #482"
)]
pub use placement::*;

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use crate::domain::auth::{ActorName, NodeAid, PrincipalAid, ScopedActorId};
    use crate::domain::durable::HostingEpoch;

    #[test]
    fn sibling_auth_and_durable_types_resolve_through_crate_domain() {
        let node = NodeAid::try_from(Box::<str>::from("node-alpha")).expect("valid node AID");
        let controller =
            PrincipalAid::try_from(Box::<str>::from("principal-alpha")).expect("valid principal");
        let name = ActorName::try_from(Box::<str>::from("cart-1")).expect("valid actor name");
        let actor = ScopedActorId { controller, name };
        let epoch = HostingEpoch::new(NonZeroU64::MIN);

        assert_eq!(node.as_str(), "node-alpha");
        assert_eq!(actor.controller.as_str(), "principal-alpha");
        assert_eq!(actor.name.as_str(), "cart-1");
        assert_eq!(epoch.get(), NonZeroU64::MIN);
    }
}
