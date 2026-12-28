//! Inbound job route exposure, discovery republication, and signed delivery
//! admission (`ADP-08`, `DISC-02`, `DISC-03`, `OUT-02`, `OUT-05`).

use core::fmt;
use core::future::Future;
use core::num::NonZeroU32;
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
    JOB_DELIVER_OPERATION, ReceivedJob, WireJobReply, WireJobRequest, is_job_protocol,
};
use super::{JOB_WIRE_SCHEMA_VERSION, JobRouteError, job_key, job_protocol_name};
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementError, AdvertisementRoute, AdvertisementVersion,
    AuthorityRevision, AuthorizationDenial, CallerSession, ForwardingSupport, OperationPermission,
    ProofSubject, ProtocolName, RequestBinding, RequestScope,
};
use crate::ports::job::{JobDelivery, JobQueueName};

/// One verified, replay-checked, authorized inbound job delivery admitted by the mesh.
#[must_use]
pub struct InboundJobDelivery {
    pub(super) caller: CallerSession,
    pub(super) scope: RequestScope,
    pub(super) job: ReceivedJob,
}

impl InboundJobDelivery {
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

    /// The delivery a recipient entity deduplicates by (`OUT-05`).
    ///
    /// Its reach is [`JobReach::OtherStore`](crate::ports::job::JobReach::OtherStore): the
    /// sender's queue table is not readable here.
    #[must_use]
    pub const fn delivery(&self) -> &JobDelivery {
        &self.job.delivery
    }

    /// Which attempt of this occurrence the sender is running, counted from 1.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU32 {
        self.job.attempt
    }
}

// Redacts raw payload and origin bytes from diagnostic output (`OBS-05`).
impl fmt::Debug for InboundJobDelivery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InboundJobDelivery")
            .field("caller", &self.caller)
            .field("scope", &self.scope)
            .field("delivery", self.delivery())
            .field("attempt", &self.job.attempt)
            .finish()
    }
}

/// Authoritative recipient outcome reported by a [`JobResponder`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobDeliveryOutcome {
    /// Recipient durably committed the delivery for the first time (`Handled::Decided(Changed | NoOp)`).
    Committed,
    /// Recipient had already committed this occurrence of the job (`Handled::Recorded`, `OUT-05`).
    Recorded,
    /// Transport/ingress accepted the delivery without proving durable recipient commit. The
    /// sender runs the job again.
    TransportAccepted,
    /// Recipient authoritatively rejected this attempt without recording a rejection receipt
    /// (e.g. unrecorded `Decision::Rejected`). The sender runs the job again.
    Rejected,
    /// Recipient hit a transient or uncertain failure (e.g. `EntityError::Busy` or an uncertain
    /// commit). The sender runs the job again.
    Uncertain,
}

/// Inbound Layer 3 responder receiving verified job deliveries of one exposed queue.
pub trait JobResponder: Send + Sync + 'static {
    /// Handle one verified inbound job delivery and report its authoritative outcome.
    fn deliver(
        &self,
        delivery: InboundJobDelivery,
    ) -> impl Future<Output = JobDeliveryOutcome> + Send + '_;
}

/// Move-only RAII token for an exposed inbound job route on a live mesh node.
#[must_use = "call withdraw().await to stop serving this job route and update discovery cleanly"]
pub struct JobExposure<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    protocol: Option<ProtocolName>,
}

impl<Id: MeshIdentity> JobExposure<Id> {
    /// Stop admitting new deliveries, drain retained queries, and republish this node's
    /// discovery advertisement without this queue (preserving remaining routes and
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
                .job_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                JobExposures::Open { active, .. } => active.remove(&protocol),
                JobExposures::Closed => None,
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
            match self.mesh.prepare_stable_job_advertisement(None).await {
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

impl<Id: MeshIdentity> fmt::Debug for JobExposure<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobExposure")
            .field("mesh", &self.mesh)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> Drop for JobExposure<Id> {
    fn drop(&mut self) {
        let Some(protocol) = self.protocol.take() else {
            return;
        };
        let mut exposures = self
            .mesh
            .job_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let JobExposures::Open {
            active,
            retiring,
            drop_epoch,
        } = &mut *exposures
        {
            retiring.retain(|item| !item.serving.is_finished());
            if let Some(entry) = active.remove(&protocol) {
                let _already_ended: Result<(), ()> = entry.stop.send(());
                retiring.push(RetiringJobRoute {
                    protocol,
                    serving: entry.serving,
                });
                *drop_epoch = drop_epoch.saturating_add(1);
            }
        }
    }
}

/// One active dynamically exposed job route owned by [`Mesh`].
pub(crate) struct JobRouteEntry {
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// One dropped or cancelled job serving task still draining its queryable.
pub(crate) struct RetiringJobRoute {
    protocol: ProtocolName,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle state of all dynamic inbound job exposures owned by one [`Mesh`].
pub(crate) enum JobExposures {
    Open {
        active: BTreeMap<ProtocolName, JobRouteEntry>,
        retiring: Vec<RetiringJobRoute>,
        drop_epoch: u64,
    },
    Closed,
}

impl JobExposures {
    pub(crate) const fn open() -> Self {
        Self::Open {
            active: BTreeMap::new(),
            retiring: Vec::new(),
            drop_epoch: 0,
        }
    }
}

/// Cancel-safety guard ensuring an in-flight job serving task is signalled and parked in
/// `Mesh::job_exposures.retiring` before `discovery_update` is released if the future is dropped.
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

    fn into_entry(mut self) -> Option<JobRouteEntry> {
        let stop = self.stop.take()?;
        let serving = self.serving.take()?;
        Some(JobRouteEntry { stop, serving })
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
                .job_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let JobExposures::Open { retiring, .. } = &mut *exposures {
                retiring.retain(|item| !item.serving.is_finished());
                retiring.push(RetiringJobRoute {
                    protocol: self.protocol.clone(),
                    serving,
                });
            }
        }
    }
}

#[derive(Debug)]
struct RedirectJobsUnsupported;

impl fmt::Display for RedirectJobsUnsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cannot expose job routes on a redirect discovery advertisement")
    }
}

impl Error for RedirectJobsUnsupported {}

#[derive(Debug)]
struct JobSequenceReserved;

impl fmt::Display for JobSequenceReserved {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "discovery advertisement sequence u64::MAX is reserved for terminal withdrawal",
        )
    }
}

impl Error for JobSequenceReserved {}

struct JobAdvertisementSnapshot {
    drop_epoch: u64,
    protocols: Vec<AdvertisedProtocol>,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
}

struct PreparedJobAdvertisement {
    prepared: super::super::peer_discovery::PreparedDiscovery,
    drop_epoch: u64,
}

/// Outcome of admitting one inbound job query on [`Mesh`].
#[derive(Debug)]
pub(crate) enum JobAdmission {
    Deliver {
        binding: RequestBinding,
        delivery: Box<InboundJobDelivery>,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

fn route_error_to_startup(error: JobRouteError) -> MeshStartupError {
    match error {
        JobRouteError::Key(cause) => MeshStartupError::Key(cause),
        JobRouteError::Name { field, cause } => MeshStartupError::Name { field, cause },
        invalid @ JobRouteError::InvalidQueue { .. } => {
            MeshStartupError::Declaration(Box::new(invalid))
        }
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    fn current_job_drop_epoch(&self) -> Result<u64, MeshStartupError> {
        let exposures = self
            .job_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*exposures {
            JobExposures::Open { drop_epoch, .. } => Ok(*drop_epoch),
            JobExposures::Closed => Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            ))),
        }
    }

    fn pop_retiring_for_protocol(
        &self,
        protocol: &ProtocolName,
    ) -> Result<Option<JoinHandle<Result<(), MeshCloseError>>>, MeshStartupError> {
        let mut exposures = self
            .job_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let JobExposures::Open { retiring, .. } = &mut *exposures else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        retiring.retain(|item| !item.serving.is_finished());
        let position = retiring.iter().position(|item| &item.protocol == protocol);
        Ok(position.map(|index| retiring.swap_remove(index).serving))
    }

    fn snapshot_job_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<JobAdvertisementSnapshot, MeshStartupError> {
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
                            RedirectJobsUnsupported,
                        )));
                    };
                    let prior = advertisement.version();
                    let next_version =
                        next_advertisement_version(prior, epoch).map_err(|refusal| {
                            if epoch == prior.epoch {
                                MeshStartupError::Declaration(Box::new(JobSequenceReserved))
                            } else {
                                MeshStartupError::AdvertisementDenied(refusal)
                            }
                        })?;
                    let base = direct
                        .protocols()
                        .iter()
                        .filter(|entry| !is_job_protocol(&entry.protocol))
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
                .job_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let JobExposures::Open {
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
                    schema_version: JOB_WIRE_SCHEMA_VERSION,
                });
            }
            if let Some(added) = added {
                protocols.push(AdvertisedProtocol {
                    protocol: added.clone(),
                    schema_version: JOB_WIRE_SCHEMA_VERSION,
                });
            }
            *drop_epoch
        };

        Ok(JobAdvertisementSnapshot {
            drop_epoch,
            protocols,
            forwarding,
            version,
        })
    }

    async fn prepare_stable_job_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<PreparedJobAdvertisement, MeshStartupError> {
        loop {
            let snapshot = self.snapshot_job_advertisement(added)?;
            let prepared = self
                .prepare_advertisement_with_version(
                    snapshot.protocols,
                    snapshot.forwarding,
                    snapshot.version,
                )
                .await?;
            if self.current_job_drop_epoch()? == snapshot.drop_epoch {
                return Ok(PreparedJobAdvertisement {
                    prepared,
                    drop_epoch: snapshot.drop_epoch,
                });
            }
        }
    }

    fn verify_job_open_and_unique(&self, protocol: &ProtocolName) -> Result<(), MeshStartupError> {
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
            .job_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let JobExposures::Open {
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

    /// Expose an inbound job delivery route (`bombay/v1/<deployment>/<node>/job/<queue>`)
    /// on this live mesh and advertise `job/<queue>` in signed discovery (`DISC-02`, `DISC-03`).
    pub(crate) async fn expose_jobs<R: JobResponder>(
        self: &Arc<Self>,
        queue: &JobQueueName,
        responder: R,
    ) -> Result<JobExposure<Id>, MeshStartupError> {
        let job_protocol = job_protocol_name(queue).map_err(route_error_to_startup)?;
        let route = job_key(
            self.identity_ref().deployment(),
            self.identity_ref().node_aid(),
            queue,
        )
        .map_err(route_error_to_startup)?;

        let guard = self.discovery_update_ref().lock().await;
        self.verify_job_open_and_unique(&job_protocol)?;

        loop {
            let Some(prior_serving) = self.pop_retiring_for_protocol(&job_protocol)? else {
                break;
            };
            let mut retire_prior =
                RetireOnDrop::new(self, job_protocol.clone(), None, Some(prior_serving));
            let _prior_result = retire_prior.stop_and_await().await;
        }

        let mut prepared = self
            .prepare_stable_job_advertisement(Some(&job_protocol))
            .await?;

        let Retaining {
            queryable,
            queue: retained,
        } = retaining(self.session_ref(), route, RouteCompleteness::Incomplete).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve_job(
            Arc::downgrade(self),
            queryable,
            JobRouteState {
                protocol: job_protocol.clone(),
                queue: queue.clone(),
                responder: Arc::new(responder),
            },
            retained,
            stopped,
        ));
        let mut rollback = RetireOnDrop::new(self, job_protocol.clone(), Some(stop), Some(serving));

        match self.current_job_drop_epoch() {
            Ok(epoch) if epoch == prepared.drop_epoch => {}
            Ok(_) => match self
                .prepare_stable_job_advertisement(Some(&job_protocol))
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
                .job_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                JobExposures::Open { active, .. } => {
                    active.insert(job_protocol.clone(), entry);
                    None
                }
                JobExposures::Closed => Some(entry),
            }
        };
        if let Some(entry) = closed_entry {
            let mut retire_closed =
                RetireOnDrop::new(self, job_protocol, Some(entry.stop), Some(entry.serving));
            let _drained = retire_closed.stop_and_await().await;
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        }

        Ok(JobExposure {
            mesh: Arc::clone(self),
            protocol: Some(job_protocol),
        })
    }

    /// Fence new job exposures and drain every serving task, before the actors behind
    /// them retire. A later [`Self::close`] finds none left.
    pub(crate) async fn close_job_exposures(&self) -> Result<(), MeshCloseError> {
        let guard = self.discovery_update_ref().lock().await;
        self.close_job_exposures_locked(&guard).await
    }

    /// Atomically fence new job exposures and drain all active + retiring serving tasks
    /// under `Mesh::discovery_update` during `Mesh::close()`.
    pub(in super::super) async fn close_job_exposures_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
    ) -> Result<(), MeshCloseError> {
        let previous = {
            let mut exposures = self
                .job_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *exposures, JobExposures::Closed)
        };
        let JobExposures::Open {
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

    /// Verify and authorize one inbound job request before invoking the responder.
    pub(crate) async fn admit_job(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        exposed_queue: &JobQueueName,
    ) -> Result<JobAdmission, InboundRefusal<Id::Error>> {
        if !self.assurance_matches() {
            return Err(InboundRefusal::Assurance);
        }
        json::check(protected, proof, self.limits_ref()).map_err(InboundRefusal::WireLimits)?;
        let DecodedTypedRequest {
            binding,
            arguments: wire_request,
        } = envelope::decode_request_as::<WireJobRequest>(protected)
            .map_err(InboundRefusal::Envelope)?;

        if !self.job_routes_here(&binding, protocol) {
            return Err(InboundRefusal::Misrouted);
        }
        let Some(job) = wire_request.into_validated() else {
            return Err(InboundRefusal::Envelope(EnvelopeError::Binding));
        };
        if job.delivery.queue() != exposed_queue {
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
            return Ok(JobAdmission::Denied {
                binding,
                denial: AuthorizationDenial::Forbidden,
            });
        }
        if let Err(denial) = self.identity_ref().authorize_inbound(&claims, &binding) {
            return Ok(JobAdmission::Denied { binding, denial });
        }
        let reserved = {
            let mut replay = self
                .replay_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if check_request_authority_revision(&replay, &binding, &claims).is_err() {
                return Ok(JobAdmission::Denied {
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

        Ok(JobAdmission::Deliver {
            delivery: Box::new(InboundJobDelivery {
                caller: binding.caller.clone(),
                scope: binding.scope.clone(),
                job,
            }),
            binding,
        })
    }

    fn job_routes_here(&self, binding: &RequestBinding, protocol: &ProtocolName) -> bool {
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
            && scope.operation.name.as_str() == JOB_DELIVER_OPERATION
            && scope.operation.permission == OperationPermission::Send
    }
}

struct JobRouteState<R> {
    protocol: ProtocolName,
    queue: JobQueueName,
    responder: Arc<R>,
}

impl<R> Clone for JobRouteState<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            queue: self.queue.clone(),
            responder: Arc::clone(&self.responder),
        }
    }
}

async fn serve_job<Id: MeshIdentity, R: JobResponder>(
    mesh: Weak<Mesh<Id>>,
    queryable: Queryable<()>,
    route: JobRouteState<R>,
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
                answering.spawn(answer_job(live_mesh, route.clone(), retained));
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
            answering.spawn(answer_job(live_mesh, route.clone(), retained));
        }
    }
    while answering.join_next().await.is_some() {}
    undeclare
}

async fn answer_job<Id: MeshIdentity, R: JobResponder>(
    mesh: Arc<Mesh<Id>>,
    route: JobRouteState<R>,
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
        .admit_job(&protected, &proof, &route.protocol, &route.queue)
        .await
    else {
        return;
    };
    let sealed = match admission {
        JobAdmission::Denied { binding, denial } => {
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
        JobAdmission::Deliver { binding, delivery } => {
            let run = delivery.job.run();
            let outcome = route.responder.deliver(*delivery).await;
            let reply_body = WireJobReply::new(run, outcome);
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
