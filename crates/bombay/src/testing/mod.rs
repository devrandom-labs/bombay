//! Test tools for Bombay behaviors and their configured capabilities.

use core::convert::Infallible;

use behavior::Never;

mod capabilities;
pub mod conformance;
#[cfg(all(feature = "remote", not(bombay_layer_check)))]
mod mesh;
#[cfg(all(feature = "remote", not(bombay_layer_check)))]
mod topic;

pub use capabilities::{CapabilityHost, CapabilitySender, PendingCapability, capability_host};
#[cfg(all(feature = "remote", not(bombay_layer_check)))]
pub use mesh::{SimulatedMeshIdentity, SimulatedProofError, SimulatedResponderGrant};
#[cfg(all(feature = "remote", not(bombay_layer_check)))]
pub use topic::SimulatedTopicAuthority;

#[cfg(any(not(bombay_layer_check), bombay_runtime_layer_check))]
pub mod sim {
    //! Deterministic multi-host simulation of partitions, crashes, packet schedules and clocks.

    pub use crate::sim::{
        ClusterSimulator, DropReason, HostId, HostInput, HostStep, LinkError, LinkState,
        PacketAction, PacketId, ScenarioError, ScenarioEvent, ScenarioInput, SimHost,
    };
}

/// Extract the value from a result whose error is statically uninhabited.
///
/// This is intentionally absent from [`crate::prelude`]. Import it in a test
/// module when a Behavior's error is exactly [`Never`] or [`Infallible`]. If
/// that Behavior later gains an inhabited domain error, the method stops
/// compiling instead of becoming a latent panic.
pub trait InfallibleResultExt {
    /// Successful value carried by the result.
    type Output;

    /// Return the successful value without a panic path.
    #[must_use]
    fn infallible(self) -> Self::Output;
}

impl<T> InfallibleResultExt for Result<T, Never> {
    type Output = T;

    fn infallible(self) -> Self::Output {
        match self {
            Ok(value) => value,
            Err(error) => match error {},
        }
    }
}

impl<T> InfallibleResultExt for Result<T, Infallible> {
    type Output = T;

    fn infallible(self) -> Self::Output {
        match self {
            Ok(value) => value,
            Err(error) => match error {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn move_only_value_keeps_its_exact_allocation() {
        let value = String::from("owned actions");
        let allocation = value.as_ptr();

        let moved = Result::<_, Never>::Ok(value).infallible();

        assert_eq!(moved.as_ptr(), allocation);
    }

    #[test]
    fn core_infallible_result_uses_the_same_spelling() {
        let value = Result::<_, Infallible>::Ok(41_u64).infallible();

        assert_eq!(value, 41);
    }
}

#[cfg(test)]
use crate::{MailAddr, actor};
#[cfg(test)]
use behavior::{Actions, BehaviorActed, User};

#[cfg(test)]
pub(crate) struct ShutdownLedger {
    pub(crate) entries: Vec<u64>,
    pub(crate) received: Vec<User<MailAddr, Vec<u64>>>,
}
#[cfg(test)]
#[actor]
impl ShutdownLedger {
    fn receive(&mut self, from: MailAddr, entries: Vec<u64>) -> BehaviorActed<Self> {
        self.received.push(User::new(from, entries));
        Ok(Actions::cont())
    }
}
#[cfg(test)]
pub(crate) type LedgerProtocol = ShutdownLedger;

#[cfg(test)]
pub(crate) fn bombay_source() -> std::path::PathBuf {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    if cfg!(bombay_layer_check) {
        manifest.join("../../../crates/bombay")
    } else {
        manifest.to_path_buf()
    }
}
