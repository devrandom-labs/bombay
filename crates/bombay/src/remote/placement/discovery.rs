//! Placed session binding, declared discovery, and post-startup discovery republish on [`Mesh`].

use core::cmp::Ordering;
use std::sync::PoisonError;

use super::super::mesh::{Mesh, MeshIdentity, MeshStartupError};
use super::super::outbox::{OUTBOX_WIRE_SCHEMA_VERSION, OutboxExposures};
use super::super::peer_discovery::{
    DiscoveryPublication, DiscoveryWithdrawnError, PreparedDiscovery,
};
use super::{DeclaredDiscovery, DiscoveryPublishPhase, PlacedSessionEnd};
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementVersion, AuthorizationRefusal, DiscoveryEpoch,
    ForwardingSupport,
};

/// Active outbox protocols and the drop epoch they were read at.
struct OutboxProtocols {
    drop_epoch: u64,
    protocols: Vec<AdvertisedProtocol>,
}

/// The next strictly monotonic advertisement version after `prior` under `epoch`.
///
/// A new epoch restarts at sequence `0`; the same epoch advances the sequence. A regressed
/// epoch, an exhausted sequence, or the `u64::MAX` sequence reserved for terminal withdrawal
/// is refused as stale, so no `(epoch, sequence)` pair is ever reused.
pub(in super::super) fn next_advertisement_version(
    prior: AdvertisementVersion,
    epoch: DiscoveryEpoch,
) -> Result<AdvertisementVersion, AuthorizationRefusal> {
    match epoch.cmp(&prior.epoch) {
        Ordering::Greater => Ok(AdvertisementVersion { epoch, sequence: 0 }),
        Ordering::Equal => prior
            .next_sequence()
            .filter(|next| next.sequence != u64::MAX)
            .ok_or(AuthorizationRefusal::Stale),
        Ordering::Less => Err(AuthorizationRefusal::Stale),
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Bind this node's placement session to its real runtime before discovery is prepared.
    pub(crate) async fn prepare_placed_session(
        &self,
        protocols: &[AdvertisedProtocol],
    ) -> Result<(), MeshStartupError> {
        self.identity_ref()
            .prepare_placed_session(self.runtime_ref(), protocols)
            .await
            .map_err(MeshStartupError::AdvertisementDenied)
    }

    /// Give up the placement session bound by [`Self::prepare_placed_session`] after a later
    /// startup stage failed.
    pub(crate) async fn abandon_placed_session(&self) {
        self.identity_ref().abandon_placed_session().await;
    }

    /// Fence placement acquisitions before a route drain starts (sync; idempotent).
    pub(crate) fn end_placed_session(&self, end: PlacedSessionEnd) {
        self.identity_ref().end_placed_session(end);
    }

    /// Remember the unfiltered declared discovery and return the protocols advertisable at startup.
    pub(crate) fn declare_discovery(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
    ) -> Vec<AdvertisedProtocol> {
        let _already_declared = self.declared_discovery_ref().set(DeclaredDiscovery {
            protocols: protocols.clone(),
            forwarding,
        });
        self.identity_ref()
            .advertisable_protocols(DiscoveryPublishPhase::InitialStartup, protocols)
    }

    /// Authorize, encode, and sign this node's [`NodeAdvertisement`] at sequence `0` when
    /// unpublished, or at the next strictly monotonic version when already published (`DISC-02`).
    pub(crate) async fn prepare_advertisement(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
    ) -> Result<PreparedDiscovery, MeshStartupError> {
        let version = self.republish_version()?;
        self.prepare_advertisement_with_version(protocols, forwarding, version)
            .await
    }

    /// Publish initial exposure discovery under `Mesh::discovery_update`, reusing
    /// `initial` when still `Unpublished` or strictly newer than the published
    /// version, or re-signing at the next strictly monotonic version (preserving
    /// active outbox protocols) under the lock if another startup step published
    /// concurrently (`M1`).
    pub(crate) async fn publish_initial_discovery(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
        initial: PreparedDiscovery,
    ) -> Result<(), MeshStartupError> {
        let guard = self.discovery_update_ref().lock().await;
        let needs_resign = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &*slot {
                DiscoveryPublication::Unpublished => false,
                DiscoveryPublication::Published { advertisement, .. } => {
                    advertisement.version() >= initial.advertisement.version()
                }
                DiscoveryPublication::Withdrawn => {
                    return Err(MeshStartupError::Declaration(Box::new(
                        DiscoveryWithdrawnError,
                    )));
                }
            }
        };
        let prepared = if needs_resign {
            loop {
                let outbox = self.outbox_protocols()?;
                let version = self.republish_version()?;
                let mut combined = protocols.clone();
                combined.extend(outbox.protocols);
                let candidate = self
                    .prepare_advertisement_with_version(combined, forwarding, version)
                    .await?;
                if self.outbox_protocols()?.drop_epoch == outbox.drop_epoch {
                    break candidate;
                }
            }
        } else {
            initial
        };
        self.publish_discovery_locked(&guard, prepared).await
    }

    /// Re-filter the declared protocols, keep active outbox routes, and publish the advertisement
    /// at the next strictly monotonic version. A node that declared nothing does nothing.
    pub(crate) async fn republish_discovery(&self) -> Result<(), MeshStartupError> {
        let guard = self.discovery_update_ref().lock().await;
        let Some(declared) = self.declared_discovery_ref().get() else {
            return Ok(());
        };
        loop {
            let outbox = self.outbox_protocols()?;
            let version = self.republish_version()?;
            let mut protocols = self.identity_ref().advertisable_protocols(
                DiscoveryPublishPhase::Republish,
                declared.protocols.clone(),
            );
            protocols.extend(outbox.protocols);
            let prepared = self
                .prepare_advertisement_with_version(protocols, declared.forwarding, version)
                .await?;
            if self.outbox_protocols()?.drop_epoch == outbox.drop_epoch {
                return self.publish_discovery_locked(&guard, prepared).await;
            }
        }
    }

    fn outbox_protocols(&self) -> Result<OutboxProtocols, MeshStartupError> {
        let exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let OutboxExposures::Open {
            active, drop_epoch, ..
        } = &*exposures
        else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        Ok(OutboxProtocols {
            drop_epoch: *drop_epoch,
            protocols: active
                .keys()
                .map(|protocol| AdvertisedProtocol {
                    protocol: protocol.clone(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                })
                .collect(),
        })
    }

    pub(crate) fn republish_version(&self) -> Result<AdvertisementVersion, MeshStartupError> {
        let epoch = self.identity_ref().discovery_epoch();
        let slot = self
            .discovery_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*slot {
            DiscoveryPublication::Unpublished => Ok(AdvertisementVersion { epoch, sequence: 0 }),
            DiscoveryPublication::Published { advertisement, .. } => {
                next_advertisement_version(advertisement.version(), epoch)
                    .map_err(MeshStartupError::AdvertisementDenied)
            }
            DiscoveryPublication::Withdrawn => Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            ))),
        }
    }
}
