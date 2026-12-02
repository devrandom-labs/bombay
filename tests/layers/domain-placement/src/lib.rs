//! Compile the shared placement domain with its sibling identity and epoch types.

pub(crate) mod domain {
    #[allow(unused_imports, reason = "placement source consumers arrive with #482")]
    pub(crate) use {bombay_domain_auth as auth, bombay_domain_durable as durable};
}

#[path = "../../../../crates/bombay/src/domain/placement/mod.rs"]
pub(crate) mod placement;
