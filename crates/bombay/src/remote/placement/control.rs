//! Runtime placement control shared by a [`super::PlacedMeshIdentity`] and its handles.

use core::error::Error;
use core::num::NonZeroU64;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use super::{PlacedProtocolBinding, PlacementViewCache};
use crate::ports::identity::{AdvertisedProtocol, AuthorizationRefusal, ProtocolName};
use crate::ports::placement::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, GrantAcquisition, GrantAcquisitionMode,
    GrantRenewal, Holder, OwnedCandidate, OwnershipEpoch, PlacementAuthorityPort, PlacementGrant,
    PlacementPortError, PlacementRead, PlacementScope, ReconcileOutcome,
};

/// Typed error of a local placement control operation on [`PlacedMeshControl`],
/// keeping local preconditions apart from authority-port outcomes.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum PlacedMeshControlError<Cause: Error + Send + Sync + 'static> {
    #[error("placed mesh session has not started yet")]
    NotStarted,
    #[error("protocol `{}` has no placement scope binding", .protocol.as_str())]
    UnmappedProtocol { protocol: ProtocolName },
    #[error("no local placement grant is installed for scope {scope:?}")]
    NoLocalGrant { scope: PlacementScope },
    #[error("active grant table update refused")]
    ActiveGrant(#[source] ActiveGrantError),
    #[error("placement authority port call failed")]
    Port(#[source] PlacementPortError<Cause>),
}

/// Placement state one placed identity shares with every [`PlacedMeshControl`] handle.
pub(super) struct PlacedState<Authority> {
    pub(super) authority: Arc<Authority>,
    pub(super) bindings: BTreeMap<ProtocolName, PlacedProtocolBinding>,
    pub(super) active: OnceLock<ActiveGrantTable>,
    pub(super) views: PlacementViewCache,
    pub(super) active_grants: ActiveGrantConfig,
}

impl<Authority: PlacementAuthorityPort> PlacedState<Authority> {
    pub(super) fn scope(&self, protocol: &ProtocolName) -> Option<&PlacementScope> {
        self.bindings.get(protocol).map(|binding| &binding.scope)
    }

    /// Bind the active grant table to `holder` once; a different later holder is refused.
    pub(super) fn bind(&self, holder: &Holder) -> Result<ActiveGrantTable, AuthorizationRefusal> {
        let table = self
            .active
            .get_or_init(|| ActiveGrantTable::new(holder.clone(), self.active_grants));
        if table.local_holder() == *holder {
            Ok(table.clone())
        } else {
            Err(AuthorizationRefusal::Session)
        }
    }

    fn table<Cause: Error + Send + Sync + 'static>(
        &self,
    ) -> Result<&ActiveGrantTable, PlacedMeshControlError<Cause>> {
        self.active.get().ok_or(PlacedMeshControlError::NotStarted)
    }

    /// Reserve the binding's scope, acquire it, and promote the grant live, releasing the
    /// lease best-effort when promotion fails so none is stranded.
    async fn acquire_scope(
        &self,
        table: &ActiveGrantTable,
        binding: &PlacedProtocolBinding,
        mode: GrantAcquisitionMode,
    ) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
        let reservation = table
            .reserve_scope(binding.scope.clone())
            .map_err(PlacedMeshControlError::ActiveGrant)?;
        let grant = self
            .authority
            .acquire(GrantAcquisition {
                scope: binding.scope.clone(),
                mode,
                policy: binding.policy.clone(),
                candidate: OwnedCandidate {
                    holder: table.local_holder(),
                    protocols: self.bindings.keys().cloned().collect(),
                    durability: binding.candidate_durability,
                    available: binding.candidate_resources,
                    occupants: BTreeMap::new(),
                },
            })
            .await
            .map_err(PlacedMeshControlError::Port)?;
        match reservation.promote_live(grant.clone()) {
            Ok(()) => Ok(grant),
            Err(promotion) => {
                let _released = self.authority.release(grant.claim()).await;
                Err(PlacedMeshControlError::ActiveGrant(
                    promotion.release_reservation(),
                ))
            }
        }
    }

    /// Acquire every declared bound protocol, rolling back earlier grants when one fails.
    pub(super) async fn acquire_on_start(
        &self,
        table: &ActiveGrantTable,
        protocols: &[AdvertisedProtocol],
    ) -> Result<(), AuthorizationRefusal> {
        let bindings = protocols
            .iter()
            .map(|declared| self.bindings.get(&declared.protocol))
            .collect::<Option<Vec<_>>>()
            .ok_or(AuthorizationRefusal::Hosting)?;
        let mut acquired: Vec<PlacementGrant> = Vec::with_capacity(bindings.len());
        for binding in bindings {
            match self
                .acquire_scope(table, binding, binding.acquisition_mode.clone())
                .await
            {
                Ok(grant) => acquired.push(grant),
                Err(error) => {
                    for grant in acquired.iter().rev() {
                        let _removed = table.remove_claim(grant.claim());
                        let _released = self.authority.release(grant.claim()).await;
                    }
                    return Err(startup_refusal(&error));
                }
            }
        }
        Ok(())
    }
}

/// An unavailable or uncertain authority is not a hosting refusal (`ADR 0001` Law 2).
const fn startup_refusal<Cause: Error + Send + Sync + 'static>(
    error: &PlacedMeshControlError<Cause>,
) -> AuthorizationRefusal {
    match error {
        PlacedMeshControlError::Port(
            PlacementPortError::Unavailable(_) | PlacementPortError::Uncertain(_),
        ) => AuthorizationRefusal::Unavailable(None),
        PlacedMeshControlError::NotStarted
        | PlacedMeshControlError::UnmappedProtocol { .. }
        | PlacedMeshControlError::NoLocalGrant { .. }
        | PlacedMeshControlError::ActiveGrant(_)
        | PlacedMeshControlError::Port(_) => AuthorizationRefusal::Hosting,
    }
}

/// Runtime handle, taken before the identity joins an `App`, that syncs peer grants,
/// acquires, renews, and releases local grants, and inspects the bound holder.
pub struct PlacedMeshControl<Authority: PlacementAuthorityPort> {
    state: Arc<PlacedState<Authority>>,
}

impl<Authority: PlacementAuthorityPort> Clone for PlacedMeshControl<Authority> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl<Authority: PlacementAuthorityPort> PlacedMeshControl<Authority> {
    pub(super) const fn new(state: Arc<PlacedState<Authority>>) -> Self {
        Self { state }
    }

    /// The `(node, runtime)` this node's session bound, once the mesh has started.
    #[must_use]
    pub fn local_holder(&self) -> Option<Holder> {
        self.state.active.get().map(ActiveGrantTable::local_holder)
    }

    /// This node's active grant table, once the mesh has started.
    #[must_use]
    pub fn active_grants(&self) -> Option<ActiveGrantTable> {
        self.state.active.get().cloned()
    }

    /// Observe `scope` at the authority and cache the observation for caller-side responder
    /// authority.
    ///
    /// # Errors
    /// Returns the authority port's error.
    pub async fn sync_peer_grant(
        &self,
        scope: &PlacementScope,
    ) -> Result<PlacementRead, PlacementPortError<Authority::Error>> {
        let read = self.state.authority.observe(scope).await?;
        self.state.views.record(scope, read.clone());
        Ok(read)
    }

    /// Observe `scope` at the authority and reconcile the local active grant table with it.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError::NotStarted`] or the authority port's error.
    pub async fn sync_local_grant(
        &self,
        scope: &PlacementScope,
    ) -> Result<ReconcileOutcome, PlacedMeshControlError<Authority::Error>> {
        let table = self.state.table()?;
        let read = self
            .state
            .authority
            .observe(scope)
            .await
            .map_err(PlacedMeshControlError::Port)?;
        let outcome = table.reconcile_read(scope, &read);
        self.state.views.record(scope, read);
        Ok(outcome)
    }

    /// Reserve `protocol`'s scope, acquire or supersede it per `mode`, and install the grant
    /// live, releasing it best-effort when installation fails.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError`] for an unstarted session, an unmapped protocol, an
    /// active table refusal, or the authority port's error.
    pub async fn acquire_local_grant(
        &self,
        protocol: &ProtocolName,
        mode: GrantAcquisitionMode,
    ) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
        let table = self.state.table()?;
        let binding = self.state.bindings.get(protocol).ok_or_else(|| {
            PlacedMeshControlError::UnmappedProtocol {
                protocol: protocol.clone(),
            }
        })?;
        self.state.acquire_scope(table, binding, mode).await
    }

    /// Renew the installed local grant for `scope` by `term` authority-clock ticks.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError`] for an unstarted session, a missing local grant, an
    /// active table refusal, or the authority port's error.
    pub async fn renew_local_grant(
        &self,
        scope: &PlacementScope,
        term: NonZeroU64,
    ) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
        let table = self.state.table()?;
        let grant =
            table
                .live_grant(scope)
                .ok_or_else(|| PlacedMeshControlError::NoLocalGrant {
                    scope: scope.clone(),
                })?;
        let renewed = self
            .state
            .authority
            .renew(GrantRenewal {
                claim: grant.into_claim(),
                term,
            })
            .await
            .map_err(PlacedMeshControlError::Port)?;
        table
            .renew_live(renewed.clone())
            .map_err(PlacedMeshControlError::ActiveGrant)?;
        Ok(renewed)
    }

    /// Close local admission for `scope` first, then release its grant at the authority.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError`] for an unstarted session, a missing local grant, or
    /// the authority port's error.
    pub async fn release_local_grant(
        &self,
        scope: &PlacementScope,
    ) -> Result<OwnershipEpoch, PlacedMeshControlError<Authority::Error>> {
        let table = self.state.table()?;
        let grant =
            table
                .live_grant(scope)
                .ok_or_else(|| PlacedMeshControlError::NoLocalGrant {
                    scope: scope.clone(),
                })?;
        let _closed = table.remove_claim(grant.claim());
        self.state
            .authority
            .release(grant.claim())
            .await
            .map_err(PlacedMeshControlError::Port)
    }
}
