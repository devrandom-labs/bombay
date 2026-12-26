//! Inbound actor route exposures and query answering on a running [`Mesh`].

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use zenoh::query::{Query, Queryable};

use super::binary_envelope;
use super::envelope;
use super::ingress::Charged;
use super::json;
use super::mesh::{
    Admission, CallOutput, EncodedOutput, Mesh, MeshCloseError, MeshIdentity, Responder,
    ResponderFailure, Sealed,
};
use crate::domain::wire::query::{
    CommittedFraming, ExpectedEpoch, MilestoneMode, OwnershipEpoch, QueryWireDirective,
    ResponderIdentity,
};
use crate::ports::identity::{ProofSubject, ProtocolName, RequestBinding};

pub(super) struct Route<R> {
    pub(super) protocol: ProtocolName,
    pub(super) responder: Arc<R>,
}

impl<R> Clone for Route<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            responder: Arc::clone(&self.responder),
        }
    }
}

/// One exposed actor's route on the mesh.
pub(crate) struct Exposure {
    queryable: Queryable<()>,
    complete_queryable: Option<Queryable<()>>,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl Exposure {
    pub(crate) const fn new(
        queryable: Queryable<()>,
        stop: oneshot::Sender<()>,
        serving: JoinHandle<()>,
    ) -> Self {
        Self {
            queryable,
            complete_queryable: None,
            stop,
            serving,
        }
    }

    pub(super) const fn with_complete(
        queryable: Queryable<()>,
        complete_queryable: Queryable<()>,
        stop: oneshot::Sender<()>,
        serving: JoinHandle<()>,
    ) -> Self {
        Self {
            queryable,
            complete_queryable: Some(complete_queryable),
            stop,
            serving,
        }
    }

    /// Stop admitting queries, then answer every query already retained.
    pub(crate) async fn withdraw(self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Some(complete_queryable) = self.complete_queryable
            && let Err(error) = complete_queryable.undeclare().await
        {
            MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
        }
        if let Err(error) = self.queryable.undeclare().await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
        }
        // The serving task may already have ended; it then needs no signal.
        let _already_ended: Result<(), ()> = self.stop.send(());
        if let Err(error) = self.serving.await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error));
        }
        failure.map_or(Ok(()), Err)
    }
}

pub(super) async fn serve<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut answering = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                answering.spawn(answer(Arc::clone(&mesh), route.clone(), retained));
            }
            // An unwound answer leaves only its own caller uncertain.
            Some(_answered) = answering.join_next(), if !answering.is_empty() => {}
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        answering.spawn(answer(Arc::clone(&mesh), route.clone(), retained));
    }
    while answering.join_next().await.is_some() {}
}

async fn send_accepted_milestone<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    query: &Query,
    binding: &RequestBinding,
    responder: &ResponderIdentity,
) -> Option<()> {
    let accepted = envelope::encode_accepted_reply(binding, responder).ok()?;
    if accepted.len() > mesh.limits_ref().input_bytes.get() {
        return None;
    }
    let sealed = mesh
        .seal(accepted, ProofSubject::Reply(binding))
        .await
        .ok()?;
    json::check(&sealed.protected, &sealed.proof, mesh.limits_ref()).ok()?;
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
    Some(())
}

/// Check that this node still hosts `binding` under the epoch it admitted.
///
/// A node that lost the actor while the call ran or waited proves nothing
/// about the call, so it answers nothing.
fn recheck_hosting<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
) -> Option<()> {
    let post_expected = hosting_epoch.map_or(directive.expected_epoch(), ExpectedEpoch::Exact);
    matches!(
        mesh.identity_ref().authorize_hosting(binding, post_expected),
        Ok(current) if current == hosting_epoch
    )
    .then_some(())
}

/// Seal the proof that this node shed `binding` before any method ran.
///
/// Unlike a committed reply, an oversized overload reply is dropped here: it
/// carries no output the caller could be owed an exact wire-limit refusal for.
async fn seal_overloaded_reply<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
    responder: &ResponderIdentity,
) -> Option<Sealed> {
    recheck_hosting(mesh, binding, directive, hosting_epoch)?;
    let overloaded = envelope::encode_overloaded_reply(binding, responder).ok()?;
    if overloaded.len() > mesh.limits_ref().input_bytes.get() {
        return None;
    }
    let sealed = mesh
        .seal(overloaded, ProofSubject::Reply(binding))
        .await
        .ok()?;
    json::check(&sealed.protected, &sealed.proof, mesh.limits_ref()).ok()?;
    Some(sealed)
}

async fn seal_committed_reply<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
    responder: &ResponderIdentity,
    output: &CallOutput,
) -> Option<Sealed> {
    recheck_hosting(mesh, binding, directive, hosting_epoch)?;
    let framing = if matches!(
        directive,
        QueryWireDirective::Command {
            milestones: MilestoneMode::FinalOnly,
            ..
        }
    ) && hosting_epoch.is_none()
    {
        CommittedFraming::Legacy
    } else {
        CommittedFraming::Explicit
    };
    let reply = match output.encoded_ref() {
        EncodedOutput::Json(value) => {
            envelope::encode_committed_reply(binding, responder, framing, value).ok()?
        }
        EncodedOutput::Binary(bytes) => {
            binary_envelope::encode_binary_committed_reply(binding, responder, framing, bytes)
                .ok()?
        }
    };
    // Outbound `CommittedReply` intentionally skips local `input_bytes`/`json::check` drops so
    // the caller's ingress `verify_reply_sample` surfaces exact `Uncertain(WireLimits(InputBytes |
    // ProofBytes))` instead of opaque `NoReply` (preserving pre-#476
    // `remote_edge_cases::wire_limits_exact_and_plus_one_request_reply_and_proof`).
    mesh.seal(reply, ProofSubject::Reply(binding)).await.ok()
}

async fn answer<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    retained: Charged<Query>,
) {
    // `retained` disposes the query before releasing its in-flight charge.
    let query = &retained.original;
    let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
        return;
    };
    let limits = mesh.limits_ref();
    if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
        return;
    }
    let (protected, proof) = (payload.to_bytes(), proof.to_bytes());
    // A refused request is dropped unanswered: its caller cannot tell it from a lost one.
    let Ok(admission) = mesh
        .admit_with_mutability(
            &protected,
            &proof,
            &route.protocol,
            |method| route.responder.required_permission(method),
            |method| route.responder.mutability(method),
        )
        .await
    else {
        return;
    };
    let sealed = match admission {
        Admission::Denied { binding, denial } => {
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
        Admission::Call {
            binding,
            directive,
            hosting_epoch,
            call,
        } => {
            let responder = ResponderIdentity {
                host: binding.target.clone(),
                epoch: hosting_epoch,
            };
            if matches!(
                directive,
                QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    ..
                }
            ) && send_accepted_milestone(&mesh, query, &binding, &responder)
                .await
                .is_none()
            {
                return;
            }
            let sealed = match route.responder.respond(call).await {
                Ok(output) => {
                    seal_committed_reply(
                        &mesh,
                        &binding,
                        directive,
                        hosting_epoch,
                        &responder,
                        &output,
                    )
                    .await
                }
                Err(error) => match route.responder.failure(&error) {
                    ResponderFailure::Overloaded => {
                        seal_overloaded_reply(&mesh, &binding, directive, hosting_epoch, &responder)
                            .await
                    }
                    // An unanswered call leaves its caller uncertain.
                    ResponderFailure::Unproven => None,
                },
            };
            let Some(sealed) = sealed else {
                return;
            };
            sealed
        }
    };
    // A reply the transport drops leaves the caller uncertain, as its loss in flight would.
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}
