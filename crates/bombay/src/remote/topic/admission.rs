//! Publisher/router-boundary signed topic subscriber admission and replay gate (`B6`).
//!
//! Enforces [`MeshIdentity::authorize_topic_subscribe`] against the remote
//! subscriber's cryptographically verified [`CallerSession`] before granting
//! topic subscription admission or returning buffered replay frames. Runs
//! directly inside the publisher's existing monitor loop (zero extra
//! `tokio::spawn`, zero extra locks).

use core::fmt::Write as _;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::{Arc, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::timeout_at;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::super::envelope::{self, DecodedTypedRequest};
use super::super::ingress::Charged;
use super::super::key::{self, QueryKey};
use super::super::mesh::{
    Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty, VerifiedReplyKind,
    node_key,
};
use super::super::{discovery, json};
use super::bounded_deadline;
use crate::ports::identity::{
    ActorHost, ActorName, DeploymentId, NodeAid, Operation, OperationName, OperationPermission,
    PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding, RequestScope,
    RuntimeSessionId,
};
use crate::ports::topic::TopicName;

const TOPIC_ADMISSION_OPERATION: &str = "subscribe";
const TOPIC_ADMISSION_PREFIX: &str = "bombay/v1";

/// One buffered publication returned by a publisher-boundary topic replay query (`B6`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicReplayedFrame {
    /// Monotonic publication sequence number emitted by the publisher.
    pub sequence: u64,
    /// Decoded JSON payload captured when the publisher emitted `sequence`.
    pub payload: Value,
}

/// Verified response from a publisher/router topic admission & replay query (`B6`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicSubscriptionAdmission {
    /// Authorized topic name.
    pub topic: String,
    /// Buffered replay frames strictly after the requested sequence watermark.
    pub replayed: Vec<TopicReplayedFrame>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WireTopicAdmissionRequest {
    topic: String,
    after_sequence: Option<u64>,
}

/// Deterministic, collision-free single-segment protocol name for one topic's
/// publisher/router subscriber-admission gate.
pub(super) fn topic_admission_protocol_str(topic: &TopicName) -> String {
    let digest = Sha256::digest(topic.as_str().as_bytes());
    let mut name = String::from("topic-sub-");
    for byte in &digest[..8] {
        let _ = write!(&mut name, "{byte:02x}");
    }
    name
}

pub(super) fn topic_admission_protocol(
    topic: &TopicName,
) -> Result<ProtocolName, crate::ports::identity::IdentityNameError> {
    ProtocolName::try_from(Box::<str>::from(topic_admission_protocol_str(topic)))
}

pub(super) fn topic_admission_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    topic: &TopicName,
) -> Result<QueryKey, key::Error> {
    let protocol = topic_admission_protocol_str(topic);
    QueryKey::try_from(format!(
        "{TOPIC_ADMISSION_PREFIX}/{}/{}/topic-sub/{protocol}",
        deployment.as_str(),
        node.to_qb64()
    ))
}

/// Answer one inbound signed topic-subscribe / replay query on the publisher
/// boundary (`B6`), enforcing [`MeshIdentity::authorize_topic_subscribe`]
/// before returning any replay data.
pub(super) async fn answer_topic_admission_query<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    topic: &TopicName,
    gate_protocol: &ProtocolName,
    replay_buffer: &VecDeque<TopicReplayedFrame>,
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
    let (protected, proof_bytes) = (payload.to_bytes(), proof.to_bytes());
    if !mesh.assurance_matches() || json::check(&protected, &proof_bytes, limits).is_err() {
        return;
    }
    let Ok(DecodedTypedRequest {
        binding, arguments, ..
    }) = envelope::decode_request_as::<WireTopicAdmissionRequest>(&protected)
    else {
        return;
    };
    let identity = mesh.identity_ref();
    if &binding.deployment != identity.deployment()
        || &binding.target.node != identity.node_aid()
        || &binding.target.runtime != mesh.runtime_ref()
        || binding.target.generation != 0
        || &binding.scope.tenant != identity.tenant()
        || &binding.scope.actor.controller != mesh.controller_ref()
        || binding.scope.actor.name.as_str() != gate_protocol.as_str()
        || &binding.scope.protocol != gate_protocol
        || binding.scope.operation.name.as_str() != TOPIC_ADMISSION_OPERATION
        || binding.scope.operation.permission != OperationPermission::Send
        || arguments.topic != topic.as_str()
    {
        return;
    }
    let Ok(claims) = mesh
        .verify_inbound_proofs(&binding, &protected, &proof_bytes)
        .await
    else {
        return;
    };
    let fresh = mesh
        .replay_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .inspect(&binding.caller, binding.sequence);
    if fresh.is_err() {
        return;
    }
    if let Err(denial) = identity.authorize_inbound(&claims, &binding) {
        send_signed_denial(mesh, query, &binding, denial).await;
        return;
    }
    if let Err(denial) = identity.authorize_topic_subscribe(&binding.caller, topic) {
        send_signed_denial(mesh, query, &binding, denial).await;
        return;
    }
    let reserved = mesh
        .replay_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .reserve(&binding.caller, binding.sequence);
    if reserved.is_err() {
        return;
    }
    let replayed: Vec<TopicReplayedFrame> = replay_buffer
        .iter()
        .filter(|frame| {
            arguments
                .after_sequence
                .is_none_or(|after| frame.sequence > after)
        })
        .cloned()
        .collect();
    let admission = TopicSubscriptionAdmission {
        topic: topic.as_str().to_owned(),
        replayed,
    };
    let Ok(reply_bytes) = envelope::encode_reply(&binding, &admission) else {
        return;
    };
    if reply_bytes.len() > limits.input_bytes.get() {
        return;
    }
    let Ok(sealed) = mesh.seal(reply_bytes, ProofSubject::Reply(&binding)).await else {
        return;
    };
    if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
        return;
    }
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}

async fn send_signed_denial<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    query: &Query,
    binding: &RequestBinding,
    denial: crate::ports::identity::AuthorizationDenial,
) {
    let protected = denial.protected_bytes().to_vec();
    let Ok(sealed) = mesh.seal(protected, ProofSubject::Denial(binding)).await else {
        return;
    };
    if json::check(&sealed.protected, &sealed.proof, mesh.limits_ref()).is_err() {
        return;
    }
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Ensure this node has a live signed discovery advertisement so peer
    /// runtime-session lookups succeed even on topic-only nodes (`B6`).
    pub(super) async fn ensure_discovery_published(
        &self,
    ) -> Result<(), super::super::mesh::MeshStartupError> {
        let guard = self.discovery_update_ref().lock().await;
        let unpublished = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            matches!(
                &*slot,
                super::super::peer_discovery::DiscoveryPublication::Unpublished
            )
        };
        if !unpublished {
            return Ok(());
        }
        let prepared = self
            .prepare_advertisement(
                Vec::new(),
                crate::ports::identity::ForwardingSupport::Disabled,
            )
            .await?;
        self.publish_discovery_locked(&guard, prepared).await
    }

    /// Resolve a peer node's live [`RuntimeSessionId`] via its signed discovery
    /// advertisement without requiring an application protocol entry.
    async fn resolve_peer_runtime_for_topic_gate(
        &self,
        publisher: &NodeAid,
        timeout: Duration,
    ) -> Result<RuntimeSessionId, RemoteCallError<Id::Error>> {
        let route = node_key(self.identity_ref().deployment(), publisher)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let limits = *self.limits_ref();
        let deadline = bounded_deadline(timeout);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply));
            }
            let replies = self
                .session_ref()
                .native()
                .get(route.as_str())
                .target(QueryTarget::BestMatching)
                .consolidation(ConsolidationMode::None)
                .congestion_control(CongestionControl::Drop)
                .timeout(remaining)
                .await
                .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
            loop {
                let reply = match timeout_at(deadline, replies.recv_async()).await {
                    Ok(Ok(reply)) => reply,
                    Ok(Err(_)) => break,
                    Err(_) => {
                        return Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply));
                    }
                };
                let Ok(sample) = reply.result() else {
                    continue;
                };
                let Some(proof) = sample.attachment() else {
                    continue;
                };
                if sample.payload().len() > limits.input_bytes.get()
                    || proof.len() > limits.proof_bytes.get()
                {
                    continue;
                }
                let payload = sample.payload().to_bytes();
                let proof_bytes = proof.to_bytes();
                if let Some(verified) = self
                    .verify_discovery_message(publisher, &payload, &proof_bytes)
                    .await
                    && let discovery::DiscoveryMessage::Advertisement(advertisement) =
                        verified.message
                {
                    return Ok(advertisement.runtime().clone());
                }
            }
            let wait = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_millis(25));
            if wait.is_zero() {
                return Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply));
            }
            tokio::time::sleep(wait).await;
        }
    }

    /// Send a signed topic subscription admission & replay query to `publisher`
    /// (`B6`), evaluated on the publisher boundary through
    /// [`MeshIdentity::authorize_topic_subscribe`].
    pub(crate) async fn request_topic_subscription_admission(
        self: &Arc<Self>,
        publisher: &NodeAid,
        topic: &TopicName,
        after_sequence: Option<u64>,
        timeout: Duration,
    ) -> Result<TopicSubscriptionAdmission, RemoteCallError<Id::Error>> {
        if !self.assurance_matches() {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        let identity = self.identity_ref();
        let gate_protocol = topic_admission_protocol(topic).map_err(|_err| {
            RemoteCallError::Refused(RemoteRefusal::Key(key::Error::ReservedCharacter))
        })?;
        let send_key = topic_admission_key(identity.deployment(), publisher, topic)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let host_runtime = self
            .resolve_peer_runtime_for_topic_gate(publisher, timeout)
            .await?;
        let sequence = self
            .issue(&host_runtime)
            .map_err(|exhausted| RemoteCallError::Refused(RemoteRefusal::Sequence(exhausted)))?;
        let actor_name =
            ActorName::try_from(Box::<str>::from(gate_protocol.as_str())).map_err(|_err| {
                RemoteCallError::Refused(RemoteRefusal::Key(key::Error::ReservedCharacter))
            })?;
        let operation_name = OperationName::try_from(Box::<str>::from(TOPIC_ADMISSION_OPERATION))
            .map_err(|_| {
            RemoteCallError::Refused(RemoteRefusal::Key(key::Error::ReservedCharacter))
        })?;
        let binding = RequestBinding {
            deployment: identity.deployment().clone(),
            target: ActorHost {
                node: publisher.clone(),
                runtime: host_runtime,
                generation: 0,
            },
            scope: RequestScope {
                tenant: identity.tenant().clone(),
                actor: crate::ports::identity::ScopedActorId {
                    controller: PrincipalAid::from(publisher.clone()),
                    name: actor_name,
                },
                protocol: gate_protocol,
                operation: Operation {
                    name: operation_name,
                    permission: OperationPermission::Send,
                },
            },
            caller: self.caller_ref().clone(),
            sequence,
            grant_issuer: identity.topic_grant_issuer(topic),
            authority_revision: identity.topic_authority_revision(topic),
            forwarding: None,
        };
        let request = WireTopicAdmissionRequest {
            topic: topic.as_str().to_owned(),
            after_sequence,
        };
        let protected = envelope::encode_request(&binding, &request)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Envelope(cause)))?;
        let limits = self.limits_ref();
        if protected.len() > limits.input_bytes.get() {
            return Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::InputBytes,
            )));
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::Request(&binding),
            })
            .await
            .map_err(RemoteCallError::Protection)?;
        json::check(&protected, &proof, limits)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::WireLimits(cause)))?;

        let deadline = bounded_deadline(timeout);
        let replies = self
            .session_ref()
            .native()
            .get(String::from(send_key))
            .payload(protected)
            .attachment(proof.into_vec())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout.saturating_add(Duration::from_secs(1)))
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;

        let mut last_uncertainty = RemoteUncertainty::NoReply;
        loop {
            let reply = match timeout_at(deadline, replies.recv_async()).await {
                Ok(Ok(reply)) => reply,
                Ok(Err(_)) | Err(_) => {
                    return Err(RemoteCallError::Uncertain(last_uncertainty));
                }
            };
            match self.verify_reply_sample(&binding, &reply).await {
                Ok(verified) => match verified.kind {
                    VerifiedReplyKind::Denial(denial) => {
                        return Err(RemoteCallError::Denied(denial));
                    }
                    VerifiedReplyKind::Reply => {
                        let decoded: TopicSubscriptionAdmission =
                            envelope::decode_reply(&verified.protected, &binding).map_err(
                                |cause| {
                                    RemoteCallError::Uncertain(RemoteUncertainty::Envelope(cause))
                                },
                            )?;
                        return Ok(decoded);
                    }
                },
                Err(uncertainty) => {
                    last_uncertainty = uncertainty;
                }
            }
        }
    }
}
