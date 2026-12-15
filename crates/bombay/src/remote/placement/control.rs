//! Runtime placement control shared by a [`super::PlacedMeshIdentity`] and its handles.

use core::error::Error;
use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use super::{PlacedProtocolBinding, PlacementViewCache, belongs_to};
use crate::ports::identity::{
    AdvertisedProtocol, AuthorizationRefusal, DeploymentId, ProtocolName, TenantId,
};
use crate::ports::placement::{
    ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, FenceRefusal, GrantAcquisition,
    GrantAcquisitionMode, GrantRenewal, Holder, MembershipRefusal, OwnedCandidate,
    OwnedPlacementRefusal, OwnershipEpoch, PlacementAuthorityPort, PlacementClaim, PlacementGrant,
    PlacementPortError, PlacementRead, PlacementScope, ReconcileOutcome,
};

/// A placement claim the authority did not release because it was unreachable or its outcome is
/// uncertain; retry [`PlacementAuthorityPort::release`] with `claim` so its lease is not stranded
/// until expiry. A claim the authority reports already gone is never an `UnreleasedClaim`.
#[must_use]
#[derive(Debug, thiserror::Error)]
#[error("placement authority did not release the claim at epoch {:?}", .claim.epoch)]
pub struct UnreleasedClaim<Cause: Error + Send + Sync + 'static> {
    pub claim: PlacementClaim,
    #[source]
    pub cause: PlacementPortError<Cause>,
}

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
    #[error("local admission closed but the placement authority did not release the grant")]
    Release(#[source] Box<UnreleasedClaim<Cause>>),
    #[error("a later mesh startup stage failed after placement grants were acquired")]
    StartupAbandoned,
    #[error(
        "rolling back a failed placement acquisition left {} claim(s) unreleased",
        .unreleased.len()
    )]
    RollbackIncomplete {
        #[source]
        failure: Box<Self>,
        unreleased: Vec<UnreleasedClaim<Cause>>,
    },
}

/// The bound `(node, runtime)` table and the protocols this node may claim as a candidate:
/// exactly those it declared at startup, so it never claims a protocol it does not expose.
pub(super) struct PlacedSession {
    pub(super) table: ActiveGrantTable,
    candidate_protocols: BTreeSet<ProtocolName>,
}

/// Placement state one placed identity shares with every [`PlacedMeshControl`] handle.
pub(super) struct PlacedState<Authority: PlacementAuthorityPort> {
    authority: Arc<Authority>,
    bindings: BTreeMap<ProtocolName, PlacedProtocolBinding>,
    pub(super) session: OnceLock<PlacedSession>,
    pub(super) views: PlacementViewCache,
    active_grants: ActiveGrantConfig,
    startup_failure: Mutex<Option<PlacedMeshControlError<Authority::Error>>>,
}

impl<Authority: PlacementAuthorityPort> PlacedState<Authority> {
    pub(super) fn new(
        authority: Arc<Authority>,
        bindings: BTreeMap<ProtocolName, PlacedProtocolBinding>,
        views: PlacementViewCache,
        active_grants: ActiveGrantConfig,
    ) -> Self {
        Self {
            authority,
            bindings,
            session: OnceLock::new(),
            views,
            active_grants,
            startup_failure: Mutex::new(None),
        }
    }

    pub(super) fn scope(&self, protocol: &ProtocolName) -> Option<&PlacementScope> {
        self.bindings.get(protocol).map(|binding| &binding.scope)
    }

    /// Refuse a binding this identity could never host under a placement grant: a protocol with
    /// a `/`, which no actor route carries, including every `outbox/<family>` route (node-pinned,
    /// advertised without a grant, and admitted without `authorize_hosting`, card #902), or a
    /// scope in another deployment or tenant.
    pub(super) fn check_bindings(
        &self,
        deployment: &DeploymentId,
        tenant: &TenantId,
    ) -> Result<(), AuthorizationRefusal> {
        self.bindings.values().try_for_each(|binding| {
            if binding.protocol.as_str().contains('/') {
                Err(AuthorizationRefusal::Hosting)
            } else if belongs_to(&binding.scope, deployment, tenant) {
                Ok(())
            } else {
                Err(AuthorizationRefusal::Binding)
            }
        })
    }

    /// Bind the session to `holder` once; a different later holder is refused.
    pub(super) fn bind(
        &self,
        holder: &Holder,
        declared: &[AdvertisedProtocol],
    ) -> Result<&PlacedSession, AuthorizationRefusal> {
        let session = self.session.get_or_init(|| PlacedSession {
            table: ActiveGrantTable::new(holder.clone(), self.active_grants),
            candidate_protocols: declared
                .iter()
                .map(|entry| entry.protocol.clone())
                .collect(),
        });
        if session.table.local_holder() == *holder {
            Ok(session)
        } else {
            Err(AuthorizationRefusal::Session)
        }
    }

    fn started<Cause: Error + Send + Sync + 'static>(
        &self,
    ) -> Result<&PlacedSession, PlacedMeshControlError<Cause>> {
        self.session.get().ok_or(PlacedMeshControlError::NotStarted)
    }

    /// Reserve the binding's scope, acquire it, and promote the grant live. When promotion
    /// fails, release the lease only if it is this holder's claim on this binding's scope.
    async fn acquire_scope(
        &self,
        session: &PlacedSession,
        binding: &PlacedProtocolBinding,
        mode: GrantAcquisitionMode,
    ) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
        let table = &session.table;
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
                    protocols: session.candidate_protocols.clone(),
                    durability: binding.candidate_durability,
                    available: binding.candidate_resources,
                    occupants: BTreeMap::new(),
                },
            })
            .await
            .map_err(PlacedMeshControlError::Port)?;
        let Err(promotion) = reservation.promote_live(grant.clone()) else {
            return Ok(grant);
        };
        let claim = grant.into_claim();
        let unreleased = if claim.holder == table.local_holder() && claim.scope == binding.scope {
            self.release_claim(claim).await
        } else {
            None
        };
        let failure = PlacedMeshControlError::ActiveGrant(promotion.release_reservation());
        Err(match unreleased {
            Some(unreleased) => PlacedMeshControlError::RollbackIncomplete {
                failure: Box::new(failure),
                unreleased: vec![unreleased],
            },
            None => failure,
        })
    }

    /// Release `claim` at the authority, returning it when the authority did not and the claim
    /// is not already relinquished.
    async fn release_claim(
        &self,
        claim: PlacementClaim,
    ) -> Option<UnreleasedClaim<Authority::Error>> {
        let released = self.authority.release(&claim).await;
        released
            .err()
            .filter(|cause| !cause.is_relinquished())
            .map(|cause| UnreleasedClaim { claim, cause })
    }

    /// Retain `failure` for [`PlacedMeshControl::take_startup_failure`] and return its refusal.
    fn refuse_startup(
        &self,
        failure: PlacedMeshControlError<Authority::Error>,
    ) -> AuthorizationRefusal {
        let refusal = startup_refusal(&failure);
        *self.startup_failure.lock() = Some(failure);
        refusal
    }

    /// Acquire every declared bound protocol, rolling back earlier grants when one fails and
    /// retaining the typed failure for [`PlacedMeshControl::take_startup_failure`].
    pub(super) async fn acquire_on_start(
        &self,
        session: &PlacedSession,
        protocols: &[AdvertisedProtocol],
    ) -> Result<(), AuthorizationRefusal> {
        let bindings = protocols
            .iter()
            .map(|declared| {
                self.bindings.get(&declared.protocol).ok_or_else(|| {
                    PlacedMeshControlError::UnmappedProtocol {
                        protocol: declared.protocol.clone(),
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|failure| self.refuse_startup(failure))?;
        let mut acquired: Vec<PlacementGrant> = Vec::with_capacity(bindings.len());
        for binding in bindings {
            match self
                .acquire_scope(session, binding, binding.acquisition_mode.clone())
                .await
            {
                Ok(grant) => acquired.push(grant),
                Err(error) => {
                    let failure = self.roll_back(&session.table, acquired, error).await;
                    return Err(self.refuse_startup(failure));
                }
            }
        }
        Ok(())
    }

    /// Abandon a session whose later mesh startup stage failed: close local admission for every
    /// bound scope's live grant before the first release, then release each at the authority,
    /// retaining any claim the authority did not release for
    /// [`PlacedMeshControl::take_startup_failure`].
    pub(super) async fn abandon_session(&self) {
        let Some(session) = self.session.get() else {
            return;
        };
        let removed = self
            .bindings
            .values()
            .map(|binding| &binding.scope)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|scope| {
                session
                    .table
                    .live_grant(scope)
                    .and_then(|live| session.table.remove_claim(live.claim()))
            })
            .collect::<Vec<_>>();
        let mut unreleased = Vec::new();
        for grant in removed {
            if let Some(claim) = self.release_claim(grant.into_claim()).await {
                unreleased.push(claim);
            }
        }
        if !unreleased.is_empty() {
            *self.startup_failure.lock() = Some(PlacedMeshControlError::RollbackIncomplete {
                failure: Box::new(PlacedMeshControlError::StartupAbandoned),
                unreleased,
            });
        }
    }

    /// Close local admission for each earlier grant, newest first, then release it at the
    /// authority, folding every unreleased claim into the returned failure.
    async fn roll_back(
        &self,
        table: &ActiveGrantTable,
        acquired: Vec<PlacementGrant>,
        error: PlacedMeshControlError<Authority::Error>,
    ) -> PlacedMeshControlError<Authority::Error> {
        let mut unreleased = Vec::new();
        for grant in acquired.into_iter().rev() {
            let _closed = table.remove_claim(grant.claim());
            if let Some(claim) = self.release_claim(grant.into_claim()).await {
                unreleased.push(claim);
            }
        }
        if unreleased.is_empty() {
            return error;
        }
        match error {
            PlacedMeshControlError::RollbackIncomplete {
                failure,
                unreleased: mut earlier,
            } => {
                earlier.append(&mut unreleased);
                PlacedMeshControlError::RollbackIncomplete {
                    failure,
                    unreleased: earlier,
                }
            }
            failure => PlacedMeshControlError::RollbackIncomplete {
                failure: Box::new(failure),
                unreleased,
            },
        }
    }
}

/// Startup hook refusal for a typed placement failure: an unavailable or uncertain authority is
/// `Unavailable`, a stale epoch `Stale`, an expired lease `Expired`, never a hosting refusal
/// (`ADR 0001` Law 2).
pub(super) fn startup_refusal<Cause: Error + Send + Sync + 'static>(
    error: &PlacedMeshControlError<Cause>,
) -> AuthorizationRefusal {
    match error {
        PlacedMeshControlError::Port(port) => port_refusal(port),
        PlacedMeshControlError::Release(unreleased) => port_refusal(&unreleased.cause),
        PlacedMeshControlError::ActiveGrant(ActiveGrantError::StaleEpoch { .. }) => {
            AuthorizationRefusal::Stale
        }
        PlacedMeshControlError::RollbackIncomplete { failure, .. } => startup_refusal(failure),
        PlacedMeshControlError::NotStarted
        | PlacedMeshControlError::StartupAbandoned
        | PlacedMeshControlError::UnmappedProtocol { .. }
        | PlacedMeshControlError::NoLocalGrant { .. }
        | PlacedMeshControlError::ActiveGrant(_) => AuthorizationRefusal::Hosting,
    }
}

const fn port_refusal<Cause: Error + Send + Sync + 'static>(
    port: &PlacementPortError<Cause>,
) -> AuthorizationRefusal {
    match port {
        PlacementPortError::Unavailable(_)
        | PlacementPortError::Uncertain(_)
        | PlacementPortError::Membership(MembershipRefusal::Unavailable) => {
            AuthorizationRefusal::Unavailable(None)
        }
        PlacementPortError::Fence(fence)
        | PlacementPortError::Refused(OwnedPlacementRefusal::Fence(fence)) => fence_refusal(*fence),
        PlacementPortError::Membership(_)
        | PlacementPortError::Refused(_)
        | PlacementPortError::CapacityExhausted => AuthorizationRefusal::Hosting,
    }
}

const fn fence_refusal(fence: FenceRefusal) -> AuthorizationRefusal {
    match fence {
        FenceRefusal::Unavailable => AuthorizationRefusal::Unavailable(None),
        FenceRefusal::Epoch(_) => AuthorizationRefusal::Stale,
        FenceRefusal::Expired { .. } => AuthorizationRefusal::Expired,
        FenceRefusal::WrongScope | FenceRefusal::Vacant { .. } | FenceRefusal::WrongHolder => {
            AuthorizationRefusal::Hosting
        }
    }
}

/// Runtime handle, taken before the identity joins an `App`, that syncs peer grants,
/// acquires, renews, and releases local grants, and inspects the bound holder.
///
/// Nothing reconciles automatically: a host superseded at the authority keeps admitting under
/// its installed grant until [`Self::sync_local_grant`] observes the supersession or the
/// grant's lease expires on the authority clock.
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
        self.state
            .session
            .get()
            .map(|session| session.table.local_holder())
    }

    /// This node's active grant table, once the mesh has started.
    #[must_use]
    pub fn active_grants(&self) -> Option<ActiveGrantTable> {
        self.state
            .session
            .get()
            .map(|session| session.table.clone())
    }

    /// Take the typed failure behind the last refused `AcquireOnStart` startup, including any
    /// claim its rollback could not release. A startup refused by a later mesh stage after
    /// acquisition releases its grants and retains only unreleased claims, under
    /// [`PlacedMeshControlError::StartupAbandoned`]. The startup hook can report only an
    /// `AuthorizationRefusal`, so an `Uncertain` acquire is distinguishable only here; the
    /// error is moved out because its authority cause need not be `Clone`.
    #[must_use]
    pub fn take_startup_failure(&self) -> Option<PlacedMeshControlError<Authority::Error>> {
        self.state.startup_failure.lock().take()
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
        let session = self.state.started()?;
        let read = self
            .state
            .authority
            .observe(scope)
            .await
            .map_err(PlacedMeshControlError::Port)?;
        let outcome = session.table.reconcile_read(scope, &read);
        self.state.views.record(scope, read);
        Ok(outcome)
    }

    /// Reserve `protocol`'s scope, acquire or supersede it per `mode`, and install the grant
    /// live, releasing it best-effort when installation fails. The candidate offers only the
    /// protocols this node declared at startup.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError`] for an unstarted session, an unmapped protocol, an
    /// active table refusal, or the authority port's error.
    pub async fn acquire_local_grant(
        &self,
        protocol: &ProtocolName,
        mode: GrantAcquisitionMode,
    ) -> Result<PlacementGrant, PlacedMeshControlError<Authority::Error>> {
        let session = self.state.started()?;
        let binding = self.state.bindings.get(protocol).ok_or_else(|| {
            PlacedMeshControlError::UnmappedProtocol {
                protocol: protocol.clone(),
            }
        })?;
        self.state.acquire_scope(session, binding, mode).await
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
        let table = &self.state.started()?.table;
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
    /// Admission stays closed when the release fails, and the table no longer holds the grant,
    /// so a repeated call returns [`PlacedMeshControlError::NoLocalGrant`]: retry
    /// [`PlacementAuthorityPort::release`] with the claim carried by
    /// [`PlacedMeshControlError::Release`] instead. A claim the authority reports already gone
    /// (superseded, expired, vacated, or another holder's) returns
    /// [`PlacedMeshControlError::Port`] with that fence refusal and needs no retry.
    ///
    /// # Errors
    /// Returns [`PlacedMeshControlError`] for an unstarted session, a missing local grant, or
    /// an unreleased claim with the authority port's error.
    pub async fn release_local_grant(
        &self,
        scope: &PlacementScope,
    ) -> Result<OwnershipEpoch, PlacedMeshControlError<Authority::Error>> {
        let table = &self.state.started()?.table;
        let grant =
            table
                .live_grant(scope)
                .ok_or_else(|| PlacedMeshControlError::NoLocalGrant {
                    scope: scope.clone(),
                })?;
        let _closed = table.remove_claim(grant.claim());
        let released = self.state.authority.release(grant.claim()).await;
        released.map_err(|cause| {
            if cause.is_relinquished() {
                PlacedMeshControlError::Port(cause)
            } else {
                PlacedMeshControlError::Release(Box::new(UnreleasedClaim {
                    claim: grant.into_claim(),
                    cause,
                }))
            }
        })
    }
}
