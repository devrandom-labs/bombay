//! Test tools for Bombay behaviors and their configured capabilities.

use core::convert::Infallible;

use behavior::Never;

mod capabilities;
pub mod conformance;
#[cfg(test)]
mod identity_receipts;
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
    //!
    //! The simulator holds no random state and reads no clock: equal inputs to deterministic
    //! hosts give equal [`ScenarioEvent`] traces. A campaign therefore replays from one `u64`
    //! when it draws every input from a generator seeded with that value. A host must also be
    //! deterministic: no wall clock, no operating system randomness, no `HashMap` iteration.
    //!
    //! Two global clocks move independently: monotonic time ([`ScenarioInput::AdvanceMonotonic`],
    //! [`HostInput::Tick`]) and authority time ([`ScenarioInput::AdvanceAuthority`],
    //! [`HostStep::authority`]). A host with a skewed clock keeps its own offset in
    //! [`SimHost::Config`].
    //!
    //! ```
    //! use std::collections::BTreeSet;
    //! use std::num::NonZeroUsize;
    //! use std::sync::Arc;
    //! use std::time::Duration;
    //!
    //! use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
    //! use bombay::testing::sim::{
    //!     ClusterSimulator, HostId, HostInput, HostStep, LinkError, LinkState, PacketAction,
    //!     ScenarioError, ScenarioEvent, ScenarioInput, SimHost,
    //! };
    //! use proptest::prelude::Rng;
    //! use proptest::test_runner::{RngAlgorithm, TestRng};
    //!
    //! struct Node {
    //!     clock_ahead: Duration,
    //! }
    //!
    //! struct Outbound {
    //!     to: Endpoint,
    //!     byte: u8,
    //! }
    //!
    //! #[derive(Debug, Eq, PartialEq)]
    //! enum Seen {
    //!     Sent(Handoff<LinkError>),
    //!     Received(Datagram),
    //!     LocalClock(Duration),
    //! }
    //!
    //! impl SimHost for Node {
    //!     type Config = Duration;
    //!     type Input = Outbound;
    //!     type Observation = Seen;
    //!     type StartupError = std::convert::Infallible;
    //!
    //!     fn boot(ahead: &Duration, _: &Endpoint, _: Duration) -> Result<Self, Self::StartupError> {
    //!         Ok(Self { clock_ahead: *ahead })
    //!     }
    //!
    //!     fn advance(&mut self, input: HostInput<Outbound>, step: &mut HostStep<'_, Seen>) {
    //!         let seen = match input {
    //!             HostInput::Local(Outbound { to, byte }) => {
    //!                 Seen::Sent(step.try_send(&to, Datagram::new(Arc::from([byte]), Arc::from([]))))
    //!             }
    //!             HostInput::Packet { datagram, .. } => Seen::Received(datagram),
    //!             HostInput::Tick(now) => Seen::LocalClock(now + self.clock_ahead),
    //!         };
    //!         step.observe(seen);
    //!     }
    //! }
    //!
    //! const LEFT: HostId = HostId::new(0);
    //! const RIGHT: HostId = HostId::new(1);
    //!
    //! fn campaign(seed: u64) -> Result<Vec<ScenarioEvent<Seen>>, Box<dyn std::error::Error>> {
    //!     let mut key = [0; 32];
    //!     key[..8].copy_from_slice(&seed.to_le_bytes());
    //!     let mut rng = TestRng::from_seed(RngAlgorithm::ChaCha, &key);
    //!
    //!     let ahead = Duration::from_millis(u64::from(rng.next_u32() % 10_000));
    //!     let clocks = vec![Duration::ZERO, ahead];
    //!     let limit = NonZeroUsize::new(16).ok_or("empty packet queue")?;
    //!     let mut sim = ClusterSimulator::<Node>::new(clocks, limit)?;
    //!     let mut trace = sim.advance(ScenarioInput::Start(LEFT))?;
    //!     trace.extend(sim.advance(ScenarioInput::Start(RIGHT))?);
    //!     let mut now = Duration::ZERO;
    //!     for byte in 0..=u8::MAX {
    //!         let Some(to) = trace.iter().rev().find_map(|event| match event {
    //!             ScenarioEvent::Started { host: RIGHT, endpoint } => Some(endpoint.clone()),
    //!             _ => None,
    //!         }) else {
    //!             return Err("the right host never started".into());
    //!         };
    //!         let input = Outbound { to, byte };
    //!         trace.extend(sim.advance(ScenarioInput::Local { host: LEFT, input })?);
    //!
    //!         for _ in 0..2 {
    //!             let pending: Vec<_> = sim.pending().collect();
    //!             let Some(&id) = pending.get(rng.next_u32() as usize % pending.len().max(1)) else {
    //!                 break;
    //!             };
    //!             let action = match rng.next_u32() % 8 {
    //!                 0 => PacketAction::Drop,
    //!                 1 => PacketAction::Duplicate,
    //!                 2 => PacketAction::Delay { until: now + Duration::from_secs(1) },
    //!                 _ => PacketAction::Deliver,
    //!             };
    //!             match sim.advance(ScenarioInput::Packet { id, action }) {
    //!                 Ok(events) => trace.extend(events),
    //!                 Err(ScenarioError::NotDue(_) | ScenarioError::PacketCapacity) => {}
    //!                 Err(error) => return Err(error.into()),
    //!             }
    //!         }
    //!         match rng.next_u32() % 16 {
    //!             0 => {
    //!                 trace.extend(sim.advance(ScenarioInput::Crash(RIGHT))?);
    //!                 trace.extend(sim.advance(ScenarioInput::Start(RIGHT))?);
    //!             }
    //!             1 | 2 => {
    //!                 let state = LinkState::Partitioned;
    //!                 trace.extend(sim.advance(ScenarioInput::SetLink { from: LEFT, to: RIGHT, state })?);
    //!             }
    //!             3..=6 => {
    //!                 let state = LinkState::Connected;
    //!                 trace.extend(sim.advance(ScenarioInput::SetLink { from: LEFT, to: RIGHT, state })?);
    //!             }
    //!             _ => {
    //!                 now += Duration::from_millis(250);
    //!                 trace.extend(sim.advance(ScenarioInput::AdvanceMonotonic(now))?);
    //!             }
    //!         }
    //!     }
    //!     Ok(trace)
    //! }
    //!
    //! let trace = campaign(42)?;
    //! assert_eq!(trace, campaign(42)?);
    //! assert_ne!(trace, campaign(43)?);
    //!
    //! // The schedule reaches the host: packets arrive out of order and more than once.
    //! let received: Vec<u8> = trace
    //!     .iter()
    //!     .filter_map(|event| match event {
    //!         ScenarioEvent::Observed { observation: Seen::Received(datagram), .. } => {
    //!             datagram.protected().first().copied()
    //!         }
    //!         _ => None,
    //!     })
    //!     .collect();
    //! assert!(!received.is_sorted());
    //! assert!(received.iter().collect::<BTreeSet<_>>().len() < received.len());
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```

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
