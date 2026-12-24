//! Inbound outbox route exposure, discovery republication, and signed delivery
//! admission (`ADP-08`, `DISC-02`, `DISC-03`, `OUT-02`, `OUT-05`).

use core::fmt;
use core::future::Future;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::{Arc, PoisonError, Weak};

use tokio::sync::{MutexGuard, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use zenoh::query::{Query, Queryable};

use super::super::envelope::{self, DecodedTypedRequest, EnvelopeError};
use super::super::ingress::Charged;
use super::super::json;
use super::super::mesh::{
    InboundRefusal, Mesh, MeshCloseError, MeshIdentity, MeshStartupError, Retaining,
    RouteCompleteness, check_request_authority_revision, retaining,
};
use super::super::peer_discovery::{DiscoveryPublication, DiscoveryWithdrawnError};
use super::super::placement::{DiscoveryPublishPhase, next_advertisement_version};
use super::wire::{
    OUTBOX_DELIVER_OPERATION, ValidatedOutboxPayload, WireOutboxReply, WireOutboxRequest,
    is_outbox_protocol,
};
use super::{OUTBOX_WIRE_SCHEMA_VERSION, OutboxRouteError, outbox_key, outbox_protocol_name};
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementError, AdvertisementRoute, AdvertisementVersion,
    AuthorityRevision, AuthorizationDenial, CallerSession, ForwardingSupport, OperationPermission,
    ProofSubject, ProtocolName, RequestBinding, RequestScope,
};
use crate::ports::outbox::{
    OwnedDeliveryToken, OwnedOutboxStamp, OwnedStreamScope, PublicationAck,
};

/// One verified, replay-checked, authorized inbound outbox delivery admitted by the mesh.
#[must_use]
pub struct InboundOutboxDelivery {
    pub(super) caller: CallerSession,
    pub(super) scope: RequestScope,
    pub(super) stamp: OwnedOutboxStamp,
    pub(super) recipient: OwnedStreamScope,
    pub(super) acknowledgement: PublicationAck,
    pub(super) payload: Arc<[u8]>,
}

impl InboundOutboxDelivery {
    /// Borrow the verified original caller session.
    #[must_use]
    pub const fn caller(&self) -> &CallerSession {
        &self.caller
    }

    /// Borrow the verified inbound request scope.
    #[must_use]
    pub const fn scope(&self) -> &RequestScope {
        &self.scope
    }

    /// Borrow the unique delivery token for `OUT-05` recipient deduplication.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        self.stamp.token()
    }

    /// Borrow the full attempt correlation stamp `(token, epoch, revision)`.
    #[must_use]
    pub const fn stamp(&self) -> &OwnedOutboxStamp {
        &self.stamp
    }

    /// Borrow the durable recipient stream scope.
    #[must_use]
    pub const fn recipient(&self) -> &OwnedStreamScope {
        &self.recipient
    }

    /// Return the acknowledgement level requested by the sender's route.
    pub const fn acknowledgement(&self) -> PublicationAck {
        self.acknowledgement
    }

    /// Borrow the immutable outbox payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

// Redacts raw `payload` and `entity_id` bytes from diagnostic output (`OBS-05`).
impl fmt::Debug for InboundOutboxDelivery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InboundOutboxDelivery")
            .field("caller", &self.caller)
            .field("scope", &self.scope)
            .field("epoch", &self.stamp.epoch())
            .field("revision", &self.stamp.revision())
            .field("ordinal", &self.stamp.token().ordinal())
            .field("recipient_deployment", &self.recipient.deployment())
            .field("recipient_family", &self.recipient.family())
            .field("acknowledgement", &self.acknowledgement)
            .field("payload_len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// Authoritative recipient outcome reported by an [`OutboxResponder`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboxDeliveryOutcome {
    /// Recipient durably committed the delivery for the first time (`Handled::Decided(Changed | NoOp)`).
    Committed,
    /// Recipient deduplicated a previously committed [`OwnedDeliveryToken`] (`Handled::Recorded`, `OUT-05`).
    Recorded,
    /// Transport/ingress accepted the delivery without proving durable recipient commit.
    TransportAccepted,
    /// Recipient authoritatively rejected this attempt without recording a rejection receipt
    /// (e.g. unrecorded `Decision::Rejected`). Mapped to `PublicationRefusal::Attempt` by the sender.
    Rejected,
    /// Recipient hit a transient or uncertain failure (e.g. `EntityError::Busy` or `UncertainDelivery`).
    Uncertain,
}

/// Inbound Layer 3 responder receiving verified outbox deliveries for one exposed `<family>`.
pub trait OutboxResponder: Send + Sync + 'static {
    /// Handle one verified inbound outbox delivery and report its authoritative outcome.
    fn deliver(
        &self,
        delivery: InboundOutboxDelivery,
    ) -> impl Future<Output = OutboxDeliveryOutcome> + Send + '_;
}

/// Move-only RAII token for an exposed inbound outbox route on a live mesh node.
#[must_use = "call withdraw().await to stop serving this outbox route and update discovery cleanly"]
pub struct OutboxExposure<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    protocol: Option<ProtocolName>,
}

impl<Id: MeshIdentity> OutboxExposure<Id> {
    /// Stop admitting new deliveries, drain retained queries, and republish this node's
    /// discovery advertisement without this outbox family (preserving remaining routes and
    /// never publishing a runtime-retiring `AdvertisementWithdrawal` while the mesh stays live).
    /// On a placed node the republished advertisement also drops any actor protocol whose grant
    /// is no longer live, until `RunningApp::republish_discovery` lists it again.
    ///
    /// # Errors
    /// Returns [`MeshCloseError`] if undeclaring the queryable, joining the serving task, or
    /// republishing the updated discovery advertisement fails, including when the node's
    /// discovery epoch is behind its published one; the route is stopped first, so the published
    /// advertisement keeps listing it until a later republish succeeds.
    pub async fn withdraw(mut self) -> Result<(), MeshCloseError> {
        let guard = self.mesh.discovery_update_ref().lock().await;
        let Some(protocol) = self.protocol.take() else {
            return Ok(());
        };
        let entry = {
            let mut exposures = self
                .mesh
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                OutboxExposures::Open { active, .. } => active.remove(&protocol),
                OutboxExposures::Closed => None,
            }
        };
        let Some(entry) = entry else {
            return Ok(());
        };

        let mut retire =
            RetireOnDrop::new(&self.mesh, protocol, Some(entry.stop), Some(entry.serving));
        let mut failure = None;
        if let Err(error) = retire.stop_and_await().await {
            MeshCloseError::combine(&mut failure, error);
        }

        let is_published = {
            let slot = self
                .mesh
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            matches!(*slot, DiscoveryPublication::Published { .. })
        };
        if is_published {
            match self.mesh.prepare_stable_outbox_advertisement(None).await {
                Ok(prepared) => {
                    if let Err(error) = self
                        .mesh
                        .publish_discovery_locked(&guard, prepared.prepared)
                        .await
                    {
                        MeshCloseError::combine(
                            &mut failure,
                            MeshCloseError::Withdraw(Box::new(error)),
                        );
                    }
                }
                Err(error) => {
                    MeshCloseError::combine(
                        &mut failure,
                        MeshCloseError::Withdraw(Box::new(error)),
                    );
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<Id: MeshIdentity> fmt::Debug for OutboxExposure<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutboxExposure")
            .field("mesh", &self.mesh)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> Drop for OutboxExposure<Id> {
    fn drop(&mut self) {
        let Some(protocol) = self.protocol.take() else {
            return;
        };
        let mut exposures = self
            .mesh
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let OutboxExposures::Open {
            active,
            retiring,
            drop_epoch,
        } = &mut *exposures
        {
            retiring.retain(|item| !item.serving.is_finished());
            if let Some(entry) = active.remove(&protocol) {
                let _already_ended: Result<(), ()> = entry.stop.send(());
                retiring.push(RetiringOutbox {
                    protocol,
                    serving: entry.serving,
                });
                *drop_epoch = drop_epoch.saturating_add(1);
            }
        }
    }
}

/// One active dynamically exposed outbox route owned by [`Mesh`].
pub(crate) struct OutboxEntry {
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// One dropped or cancelled outbox serving task still draining its queryable.
pub(crate) struct RetiringOutbox {
    protocol: ProtocolName,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle state of all dynamic inbound outbox exposures owned by one [`Mesh`].
pub(crate) enum OutboxExposures {
    Open {
        active: BTreeMap<ProtocolName, OutboxEntry>,
        retiring: Vec<RetiringOutbox>,
        drop_epoch: u64,
    },
    Closed,
}

impl OutboxExposures {
    pub(crate) const fn open() -> Self {
        Self::Open {
            active: BTreeMap::new(),
            retiring: Vec::new(),
            drop_epoch: 0,
        }
    }
}

/// Cancel-safety guard ensuring an in-flight outbox serving task is signalled and parked in
/// `Mesh::outbox_exposures.retiring` before `discovery_update` is released if the future is dropped.
struct RetireOnDrop<'a, Id: MeshIdentity> {
    mesh: &'a Mesh<Id>,
    protocol: ProtocolName,
    stop: Option<oneshot::Sender<()>>,
    serving: Option<JoinHandle<Result<(), MeshCloseError>>>,
}

impl<'a, Id: MeshIdentity> RetireOnDrop<'a, Id> {
    const fn new(
        mesh: &'a Mesh<Id>,
        protocol: ProtocolName,
        stop: Option<oneshot::Sender<()>>,
        serving: Option<JoinHandle<Result<(), MeshCloseError>>>,
    ) -> Self {
        Self {
            mesh,
            protocol,
            stop,
            serving,
        }
    }

    async fn stop_and_await(&mut self) -> Result<(), MeshCloseError> {
        if let Some(stop) = self.stop.take() {
            let _already_ended: Result<(), ()> = stop.send(());
        }
        let Some(serving) = self.serving.as_mut() else {
            return Ok(());
        };
        let joined = serving.await;
        // Disarm only after the join completes so cancellation mid-await triggers `Drop`.
        self.serving = None;
        match joined {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error),
            Err(error) => Err(MeshCloseError::Serving(error)),
        }
    }

    fn into_entry(mut self) -> Option<OutboxEntry> {
        let stop = self.stop.take()?;
        let serving = self.serving.take()?;
        Some(OutboxEntry { stop, serving })
    }
}

impl<Id: MeshIdentity> Drop for RetireOnDrop<'_, Id> {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _already_ended: Result<(), ()> = stop.send(());
        }
        if let Some(serving) = self.serving.take() {
            let mut exposures = self
                .mesh
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let OutboxExposures::Open { retiring, .. } = &mut *exposures {
                retiring.retain(|item| !item.serving.is_finished());
                retiring.push(RetiringOutbox {
                    protocol: self.protocol.clone(),
                    serving,
                });
            }
        }
    }
}

#[derive(Debug)]
struct RedirectOutboxUnsupported;

impl fmt::Display for RedirectOutboxUnsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cannot expose outbox routes on a redirect discovery advertisement")
    }
}

impl Error for RedirectOutboxUnsupported {}

#[derive(Debug)]
struct OutboxSequenceReserved;

impl fmt::Display for OutboxSequenceReserved {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "discovery advertisement sequence u64::MAX is reserved for terminal withdrawal",
        )
    }
}

impl Error for OutboxSequenceReserved {}

struct OutboxAdvertisementSnapshot {
    drop_epoch: u64,
    protocols: Vec<AdvertisedProtocol>,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
}

struct PreparedOutboxAdvertisement {
    prepared: super::super::peer_discovery::PreparedDiscovery,
    drop_epoch: u64,
}

/// Outcome of admitting one inbound outbox query on [`Mesh`].
#[derive(Debug)]
pub(crate) enum OutboxAdmission {
    Deliver {
        binding: RequestBinding,
        delivery: Box<InboundOutboxDelivery>,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

fn route_error_to_startup(error: OutboxRouteError) -> MeshStartupError {
    match error {
        OutboxRouteError::Key(cause) => MeshStartupError::Key(cause),
        OutboxRouteError::Name { field, cause } => MeshStartupError::Name { field, cause },
        invalid @ OutboxRouteError::InvalidFamily { .. } => {
            MeshStartupError::Declaration(Box::new(invalid))
        }
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    fn current_outbox_drop_epoch(&self) -> Result<u64, MeshStartupError> {
        let exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*exposures {
            OutboxExposures::Open { drop_epoch, .. } => Ok(*drop_epoch),
            OutboxExposures::Closed => Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            ))),
        }
    }

    fn pop_retiring_for_protocol(
        &self,
        protocol: &ProtocolName,
    ) -> Result<Option<JoinHandle<Result<(), MeshCloseError>>>, MeshStartupError> {
        let mut exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let OutboxExposures::Open { retiring, .. } = &mut *exposures else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        retiring.retain(|item| !item.serving.is_finished());
        let position = retiring.iter().position(|item| &item.protocol == protocol);
        Ok(position.map(|index| retiring.swap_remove(index).serving))
    }

    fn snapshot_outbox_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<OutboxAdvertisementSnapshot, MeshStartupError> {
        let identity = self.identity_ref();
        let epoch = identity.discovery_epoch();
        let (published, forwarding, version) = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &*slot {
                DiscoveryPublication::Withdrawn => {
                    return Err(MeshStartupError::Declaration(Box::new(
                        DiscoveryWithdrawnError,
                    )));
                }
                DiscoveryPublication::Unpublished => (
                    Vec::new(),
                    ForwardingSupport::Disabled,
                    AdvertisementVersion { epoch, sequence: 0 },
                ),
                DiscoveryPublication::Published { advertisement, .. } => {
                    let AdvertisementRoute::Direct(direct) = advertisement.route() else {
                        return Err(MeshStartupError::Declaration(Box::new(
                            RedirectOutboxUnsupported,
                        )));
                    };
                    let prior = advertisement.version();
                    let next_version =
                        next_advertisement_version(prior, epoch).map_err(|refusal| {
                            if epoch == prior.epoch {
                                MeshStartupError::Declaration(Box::new(OutboxSequenceReserved))
                            } else {
                                MeshStartupError::AdvertisementDenied(refusal)
                            }
                        })?;
                    let base = direct
                        .protocols()
                        .iter()
                        .filter(|entry| !is_outbox_protocol(&entry.protocol))
                        .cloned()
                        .collect::<Vec<_>>();
                    (base, direct.forwarding(), next_version)
                }
            }
        };
        let mut protocols =
            identity.advertisable_protocols(DiscoveryPublishPhase::Republish, published);

        let drop_epoch = {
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
            for existing in active.keys() {
                protocols.push(AdvertisedProtocol {
                    protocol: existing.clone(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                });
            }
            if let Some(added) = added {
                protocols.push(AdvertisedProtocol {
                    protocol: added.clone(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                });
            }
            *drop_epoch
        };

        Ok(OutboxAdvertisementSnapshot {
            drop_epoch,
            protocols,
            forwarding,
            version,
        })
    }

    async fn prepare_stable_outbox_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<PreparedOutboxAdvertisement, MeshStartupError> {
        loop {
            let snapshot = self.snapshot_outbox_advertisement(added)?;
            let prepared = self
                .prepare_advertisement_with_version(
                    snapshot.protocols,
                    snapshot.forwarding,
                    snapshot.version,
                )
                .await?;
            if self.current_outbox_drop_epoch()? == snapshot.drop_epoch {
                return Ok(PreparedOutboxAdvertisement {
                    prepared,
                    drop_epoch: snapshot.drop_epoch,
                });
            }
        }
    }

    fn verify_outbox_open_and_unique(
        &self,
        protocol: &ProtocolName,
    ) -> Result<(), MeshStartupError> {
        {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*slot, DiscoveryPublication::Withdrawn) {
                return Err(MeshStartupError::Declaration(Box::new(
                    DiscoveryWithdrawnError,
                )));
            }
        }
        let mut exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let OutboxExposures::Open {
            active, retiring, ..
        } = &mut *exposures
        else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        retiring.retain(|item| !item.serving.is_finished());
        if active.contains_key(protocol) {
            return Err(MeshStartupError::Advertisement(
                AdvertisementError::DuplicateProtocol,
            ));
        }
        Ok(())
    }

    /// Expose an inbound outbox delivery route (`bombay/v1/<deployment>/<node>/outbox/<family>`)
    /// on this live mesh and advertise `outbox/<family>` in signed discovery (`DISC-02`, `DISC-03`).
    pub(crate) async fn expose_outbox<R: OutboxResponder>(
        self: &Arc<Self>,
        family: &str,
        responder: R,
    ) -> Result<OutboxExposure<Id>, MeshStartupError> {
        let outbox_protocol = outbox_protocol_name(family).map_err(route_error_to_startup)?;
        let route = outbox_key(
            self.identity_ref().deployment(),
            self.identity_ref().node_aid(),
            family,
        )
        .map_err(route_error_to_startup)?;
        let family_owned: Arc<str> = Arc::from(family);

        let guard = self.discovery_update_ref().lock().await;
        self.verify_outbox_open_and_unique(&outbox_protocol)?;

        loop {
            let Some(prior_serving) = self.pop_retiring_for_protocol(&outbox_protocol)? else {
                break;
            };
            let mut retire_prior =
                RetireOnDrop::new(self, outbox_protocol.clone(), None, Some(prior_serving));
            let _prior_result = retire_prior.stop_and_await().await;
        }

        let mut prepared = self
            .prepare_stable_outbox_advertisement(Some(&outbox_protocol))
            .await?;

        let Retaining { queryable, queue } =
            retaining(self.session_ref(), route, RouteCompleteness::Incomplete).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve_outbox(
            Arc::downgrade(self),
            queryable,
            OutboxRouteState {
                protocol: outbox_protocol.clone(),
                family: family_owned,
                responder: Arc::new(responder),
            },
            queue,
            stopped,
        ));
        let mut rollback =
            RetireOnDrop::new(self, outbox_protocol.clone(), Some(stop), Some(serving));

        match self.current_outbox_drop_epoch() {
            Ok(epoch) if epoch == prepared.drop_epoch => {}
            Ok(_) => match self
                .prepare_stable_outbox_advertisement(Some(&outbox_protocol))
                .await
            {
                Ok(refreshed) => prepared = refreshed,
                Err(error) => {
                    let _rolled_back = rollback.stop_and_await().await;
                    return Err(error);
                }
            },
            Err(error) => {
                let _rolled_back = rollback.stop_and_await().await;
                return Err(error);
            }
        }

        if let Err(error) = self
            .publish_discovery_locked(&guard, prepared.prepared)
            .await
        {
            let _rolled_back = rollback.stop_and_await().await;
            return Err(error);
        }

        let Some(entry) = rollback.into_entry() else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        let closed_entry = {
            let mut exposures = self
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                OutboxExposures::Open { active, .. } => {
                    active.insert(outbox_protocol.clone(), entry);
                    None
                }
                OutboxExposures::Closed => Some(entry),
            }
        };
        if let Some(entry) = closed_entry {
            let mut retire_closed =
                RetireOnDrop::new(self, outbox_protocol, Some(entry.stop), Some(entry.serving));
            let _drained = retire_closed.stop_and_await().await;
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        }

        Ok(OutboxExposure {
            mesh: Arc::clone(self),
            protocol: Some(outbox_protocol),
        })
    }

    /// Atomically fence new outbox exposures and drain all active + retiring serving tasks
    /// under `Mesh::discovery_update` during `Mesh::close()`.
    pub(in super::super) async fn close_outbox_exposures_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
    ) -> Result<(), MeshCloseError> {
        let previous = {
            let mut exposures = self
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *exposures, OutboxExposures::Closed)
        };
        let OutboxExposures::Open {
            active, retiring, ..
        } = previous
        else {
            return Ok(());
        };
        let mut handles = Vec::with_capacity(active.len().saturating_add(retiring.len()));
        for entry in active.into_values() {
            let _already_ended: Result<(), ()> = entry.stop.send(());
            handles.push(entry.serving);
        }
        for item in retiring {
            handles.push(item.serving);
        }
        let mut failure = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => MeshCloseError::combine(&mut failure, error),
                Err(error) => MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error)),
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Verify and authorize one inbound outbox request before invoking the responder.
    pub(crate) async fn admit_outbox(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        exposed_family: &str,
    ) -> Result<OutboxAdmission, InboundRefusal<Id::Error>> {
        if !self.assurance_matches() {
            return Err(InboundRefusal::Assurance);
        }
        json::check(protected, proof, self.limits_ref()).map_err(InboundRefusal::WireLimits)?;
        let DecodedTypedRequest {
            binding,
            arguments: wire_request,
        } = envelope::decode_request_as::<WireOutboxRequest>(protected)
            .map_err(InboundRefusal::Envelope)?;

        if !self.outbox_routes_here(&binding, protocol) {
            return Err(InboundRefusal::Misrouted);
        }
        let Some(ValidatedOutboxPayload {
            stamp,
            recipient,
            acknowledgement,
            payload,
        }) = wire_request.into_validated()
        else {
            return Err(InboundRefusal::Envelope(EnvelopeError::Binding));
        };
        if recipient.deployment() != self.identity_ref().deployment().as_str()
            || recipient.family() != exposed_family
        {
            return Err(InboundRefusal::Misrouted);
        }

        let claims = self
            .verify_inbound_proofs(&binding, protected, proof)
            .await?;
        let (fresh, revision_ok) = {
            let replay = self
                .replay_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            (
                replay.inspect(&binding.caller, binding.sequence),
                check_request_authority_revision(&replay, &binding, &claims),
            )
        };
        fresh.map_err(InboundRefusal::Replay)?;
        if revision_ok.is_err() {
            return Ok(OutboxAdmission::Denied {
                binding,
                denial: AuthorizationDenial::Forbidden,
            });
        }
        if let Err(denial) = self.identity_ref().authorize_inbound(&claims, &binding) {
            return Ok(OutboxAdmission::Denied { binding, denial });
        }
        let reserved = {
            let mut replay = self
                .replay_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if check_request_authority_revision(&replay, &binding, &claims).is_err() {
                return Ok(OutboxAdmission::Denied {
                    binding,
                    denial: AuthorizationDenial::Forbidden,
                });
            }
            let caller_revision = if binding.caller.principal == binding.grant_issuer {
                AuthorityRevision::new(binding.authority_revision)
            } else {
                AuthorityRevision::ZERO
            };
            replay.reserve_at_revision(&binding.caller, binding.sequence, caller_revision)
        };
        reserved.map_err(InboundRefusal::Replay)?;

        Ok(OutboxAdmission::Deliver {
            delivery: Box::new(InboundOutboxDelivery {
                caller: binding.caller.clone(),
                scope: binding.scope.clone(),
                stamp,
                recipient,
                acknowledgement,
                payload,
            }),
            binding,
        })
    }

    fn outbox_routes_here(&self, binding: &RequestBinding, protocol: &ProtocolName) -> bool {
        let identity = self.identity_ref();
        let scope = &binding.scope;
        &binding.deployment == identity.deployment()
            && &binding.target.node == identity.node_aid()
            && binding.target.runtime == *self.runtime_ref()
            && binding.target.generation == 0
            && binding.forwarding.is_none()
            && &scope.tenant == identity.tenant()
            && &scope.actor.controller == self.controller_ref()
            && scope.actor.name.as_str() == protocol.as_str()
            && &scope.protocol == protocol
            && scope.operation.name.as_str() == OUTBOX_DELIVER_OPERATION
            && scope.operation.permission == OperationPermission::Send
    }
}

struct OutboxRouteState<R> {
    protocol: ProtocolName,
    family: Arc<str>,
    responder: Arc<R>,
}

impl<R> Clone for OutboxRouteState<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            family: Arc::clone(&self.family),
            responder: Arc::clone(&self.responder),
        }
    }
}

async fn serve_outbox<Id: MeshIdentity, R: OutboxResponder>(
    mesh: Weak<Mesh<Id>>,
    queryable: Queryable<()>,
    route: OutboxRouteState<R>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError> {
    let mut answering = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                let Some(live_mesh) = mesh.upgrade() else { break };
                answering.spawn(answer_outbox(live_mesh, route.clone(), retained));
            }
            Some(_answered) = answering.join_next(), if !answering.is_empty() => {}
        }
    }
    let undeclare = queryable
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw);
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        if let Some(live_mesh) = mesh.upgrade() {
            answering.spawn(answer_outbox(live_mesh, route.clone(), retained));
        }
    }
    while answering.join_next().await.is_some() {}
    undeclare
}

async fn answer_outbox<Id: MeshIdentity, R: OutboxResponder>(
    mesh: Arc<Mesh<Id>>,
    route: OutboxRouteState<R>,
    retained: Charged<Query>,
) {
    let query = &retained.original;
    let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
        return;
    };
    let limits = mesh.limits_ref();
    if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
        return;
    }
    let (protected, proof) = (payload.to_bytes(), proof.to_bytes());
    let Ok(admission) = mesh
        .admit_outbox(&protected, &proof, &route.protocol, &route.family)
        .await
    else {
        return;
    };
    let sealed = match admission {
        OutboxAdmission::Denied { binding, denial } => {
            let Ok(sealed) = mesh
                .seal(
                    denial.protected_bytes().to_vec(),
                    ProofSubject::Denial(&binding),
                )
                .await
            else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
                return;
            }
            sealed
        }
        OutboxAdmission::Deliver { binding, delivery } => {
            let epoch = delivery.stamp().epoch();
            let revision = delivery.stamp().revision();
            let outcome = route.responder.deliver(*delivery).await;
            let reply_body = WireOutboxReply::new(epoch, revision, outcome);
            let Ok(reply_bytes) = envelope::encode_reply(&binding, &reply_body) else {
                return;
            };
            let Ok(sealed) = mesh.seal(reply_bytes, ProofSubject::Reply(&binding)).await else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
                return;
            }
            sealed
        }
    };
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}
