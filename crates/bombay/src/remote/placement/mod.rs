//! Layer 3 placement-backed mesh identity: binds a node's real runtime session to a
//! [`PlacementAuthorityPort`], gates discovery and inbound hosting on live
//! [`PlacementGrant`](crate::ports::placement::PlacementGrant)s, and answers caller-side
//! responder authority from authoritative observations only (`PLACE-02`, `PLACE-05`,
//! `PLACE-06`, `PLACE-11`).

mod control;
mod discovery;
mod identity;

use core::num::NonZeroUsize;
use std::collections::{BTreeMap, VecDeque};

use parking_lot::Mutex;

pub use control::{PlacedMeshControl, PlacedMeshControlError};
pub use identity::PlacedMeshIdentity;

use crate::domain::wire::query::{ExpectedEpoch, ResponderGrantRefusal};
use crate::ports::identity::{AdvertisedProtocol, ForwardingSupport, ProtocolName};
use crate::ports::placement::{
    ActiveGrantConfig, Durability, GrantAcquisitionMode, OwnedPlacementPolicy,
    PlacementAdmissionRefusal, PlacementEpochFence, PlacementRead, PlacementScope, Resources,
};

/// Whether discovery is running initial startup publication or a later runtime republish.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiscoveryPublishPhase {
    InitialStartup,
    Republish,
}

/// The unfiltered protocols and forwarding a node declared at startup.
#[derive(Clone, Debug)]
pub(super) struct DeclaredDiscovery {
    pub(super) protocols: Vec<AdvertisedProtocol>,
    pub(super) forwarding: ForwardingSupport,
}

/// Bounds of the caller-side cache of authoritative placement observations.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlacementViewConfig {
    max_scopes: NonZeroUsize,
}

impl PlacementViewConfig {
    /// Default ceiling on cached peer placement observations.
    pub const DEFAULT_MAX_SCOPES: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("positive default placement view limit") };

    /// Standard placement view bounds.
    pub const fn standard() -> Self {
        Self {
            max_scopes: Self::DEFAULT_MAX_SCOPES,
        }
    }

    /// Override the cached scope ceiling.
    pub const fn with_max_scopes(mut self, max_scopes: NonZeroUsize) -> Self {
        self.max_scopes = max_scopes;
        self
    }

    /// Maximum cached placement observations.
    #[must_use]
    pub const fn max_scopes(self) -> NonZeroUsize {
        self.max_scopes
    }
}

impl Default for PlacementViewConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Maps each exposed remote protocol to its logical shared-controller [`PlacementScope`]
/// and startup acquisition policy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacedProtocolBinding {
    pub protocol: ProtocolName,
    pub scope: PlacementScope,
    pub policy: OwnedPlacementPolicy,
    pub acquisition_mode: GrantAcquisitionMode,
    pub candidate_durability: Durability,
    pub candidate_resources: Resources,
}

/// How [`PlacedMeshIdentity`] behaves once the mesh opens its real runtime session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StartupPlacementMode {
    /// Acquire (or supersede, per `binding.acquisition_mode`) a live grant for every bound
    /// protocol under the real `(node, runtime)` before advertising.
    #[default]
    AcquireOnStart,
    /// Require live grants already installed for the real `(node, runtime)`; advertisement
    /// fails closed when one is absent.
    RequireLiveGrant,
    /// Bind `(node, runtime)` without acquiring: advertise only currently granted protocols
    /// until the node acquires through [`PlacedMeshControl`] and republishes discovery.
    Standby,
}

/// Controller authority used when `Inner::responder_authority` supplies none.
///
/// `ExplicitTestRevision` is honoured only for a simulated test identity; a cryptographic
/// identity always fails closed to a revoked controller.
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ControllerAuthorityFallback {
    #[default]
    FailClosedRevoked,
    ExplicitTestRevision(u64),
}

/// Configuration of a [`PlacedMeshIdentity`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacedMeshConfig {
    bindings: Vec<PlacedProtocolBinding>,
    startup_mode: StartupPlacementMode,
    active_grants: ActiveGrantConfig,
    peer_views: PlacementViewConfig,
    controller_fallback: ControllerAuthorityFallback,
}

impl PlacedMeshConfig {
    /// No bindings, acquire on start, standard bounds, and a fail-closed controller fallback.
    pub const fn standard() -> Self {
        Self {
            bindings: Vec::new(),
            startup_mode: StartupPlacementMode::AcquireOnStart,
            active_grants: ActiveGrantConfig::standard(),
            peer_views: PlacementViewConfig::standard(),
            controller_fallback: ControllerAuthorityFallback::FailClosedRevoked,
        }
    }

    /// Bind one exposed protocol to its placement scope; a later binding of the same protocol
    /// replaces an earlier one.
    pub fn with_binding(mut self, binding: PlacedProtocolBinding) -> Self {
        self.bindings.push(binding);
        self
    }

    /// Select the startup placement mode.
    pub const fn with_startup_mode(mut self, mode: StartupPlacementMode) -> Self {
        self.startup_mode = mode;
        self
    }

    /// Override the local active grant table bounds.
    pub const fn with_active_grants(mut self, config: ActiveGrantConfig) -> Self {
        self.active_grants = config;
        self
    }

    /// Override the caller-side placement view bounds.
    pub const fn with_peer_views(mut self, config: PlacementViewConfig) -> Self {
        self.peer_views = config;
        self
    }

    /// Select the controller authority fallback.
    pub const fn with_controller_fallback(mut self, fallback: ControllerAuthorityFallback) -> Self {
        self.controller_fallback = fallback;
        self
    }
}

impl Default for PlacedMeshConfig {
    fn default() -> Self {
        Self::standard()
    }
}

#[derive(Debug, Default)]
struct PlacementViews {
    reads: BTreeMap<PlacementScope, PlacementRead>,
    order: VecDeque<PlacementScope>,
}

/// Bounded caller-side cache of authoritative [`PlacementRead`] observations, populated only
/// from `PlacementAuthorityPort::observe` and never from discovery (`PLACE-11`).
#[derive(Debug)]
pub(crate) struct PlacementViewCache {
    max_scopes: NonZeroUsize,
    views: Mutex<PlacementViews>,
}

impl PlacementViewCache {
    pub(crate) fn new(config: PlacementViewConfig) -> Self {
        Self {
            max_scopes: config.max_scopes(),
            views: Mutex::new(PlacementViews::default()),
        }
    }

    /// Record one observation, keeping a newer cached one and evicting the oldest scope at capacity.
    pub(crate) fn record(&self, scope: &PlacementScope, read: PlacementRead) {
        let mut views = self.views.lock();
        let older = views.reads.get(scope).is_some_and(|cached| {
            matches!((read.row(), cached.row()), (Some(next), Some(prior)) if next.now < prior.now)
        });
        if older {
            return;
        }
        if let Some(index) = views.order.iter().position(|queued| queued == scope) {
            drop(views.order.remove(index));
        } else {
            while views.reads.len() >= self.max_scopes.get() {
                let Some(oldest) = views.order.pop_front() else {
                    break;
                };
                views.reads.remove(&oldest);
            }
        }
        views.order.push_back(scope.clone());
        views.reads.insert(scope.clone(), read);
    }

    pub(crate) fn observed(&self, scope: &PlacementScope) -> Option<PlacementRead> {
        self.views.lock().reads.get(scope).cloned()
    }
}

impl From<ExpectedEpoch> for PlacementEpochFence {
    fn from(expected: ExpectedEpoch) -> Self {
        match expected {
            ExpectedEpoch::Any => Self::Any,
            ExpectedEpoch::Exact(epoch) => Self::Exact(epoch),
            ExpectedEpoch::AtLeast(epoch) => Self::AtLeast(epoch),
        }
    }
}

impl From<PlacementEpochFence> for ExpectedEpoch {
    fn from(fence: PlacementEpochFence) -> Self {
        match fence {
            PlacementEpochFence::Any => Self::Any,
            PlacementEpochFence::Exact(epoch) => Self::Exact(epoch),
            PlacementEpochFence::AtLeast(epoch) => Self::AtLeast(epoch),
        }
    }
}

/// Fail-closed projection: every refusal without its own responder class is an unauthorized host.
impl From<PlacementAdmissionRefusal> for ResponderGrantRefusal {
    fn from(refusal: PlacementAdmissionRefusal) -> Self {
        match refusal {
            PlacementAdmissionRefusal::MissingEpoch => Self::MissingEpoch,
            PlacementAdmissionRefusal::Expired { .. } => Self::GrantExpired,
            PlacementAdmissionRefusal::StaleEpoch { expected, offered } => Self::EpochMismatch {
                expected: expected.into(),
                offered,
            },
            PlacementAdmissionRefusal::WrongHost { .. }
            | PlacementAdmissionRefusal::Vacant { .. }
            | PlacementAdmissionRefusal::WrongScope
            | PlacementAdmissionRefusal::Frozen(_)
            | PlacementAdmissionRefusal::WrongGate
            | PlacementAdmissionRefusal::GateUnavailable
            | PlacementAdmissionRefusal::Unavailable => Self::UnauthorizedHost,
        }
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
mod tests;
