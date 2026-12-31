//! Publisher/router-boundary signed topic subscriber admission and replay gate (`B6`).
//!
//! Enforces [`MeshIdentity::authorize_topic_subscribe`] against the remote
//! subscriber's cryptographically verified [`CallerSession`] before granting
//! topic subscription admission or returning buffered replay frames. Runs
//! directly inside the publisher's existing monitor loop (zero extra
//! `tokio::spawn`), and reads the replay history its publications store into.

use core::fmt::Write as _;
use core::time::Duration;
use std::sync::{Arc, PoisonError};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::super::envelope::{self, InboundPayload};
use super::super::ingress::Charged;
use super::super::key::{self, QueryKey};
use super::super::keys::node_key;
use super::super::mesh::{
    Admission, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
    VerifiedReplyKind,
};
use super::super::{discovery, json};
use super::bounded_deadline;
use super::publisher::TopicPublisherInner;
use super::publisher::replay::ReplayTruncated;
use crate::domain::wire::topic::{TopicCodecError, WireTopicPublication};
use crate::ports::identity::{
    ActorHost, ActorName, EvidenceClaims, IdentityNameError, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId,
};
use crate::ports::topic::{TopicName, TopicPublicationBinding};
use crate::shared_error::SharedError;

const TOPIC_ADMISSION_OPERATION: &str = "subscribe";
const TOPIC_ADMISSION_PREFIX: &str = "bombay/v1/mesh/node";

/// One buffered publication returned by a publisher-boundary topic replay query (`B6`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicReplayedFrame {
    /// Monotonic publication sequence number emitted by the publisher.
    pub sequence: u64,
    /// Serialized JSON payload captured when the publisher emitted `sequence`.
    ///
    /// Stored as flat pre-validated JSON text so payload nesting depth does not
    /// compound with reply envelope framing.
    pub payload_json: Box<str>,
}

impl TopicReplayedFrame {
    /// Decode the replayed publication payload into its typed Rust domain value.
    ///
    /// # Errors
    /// Returns [`serde_json::Error`] if `payload_json` does not match `T`.
    pub fn decode<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.payload_json)
    }
}

/// Whether a topic replay response returned every buffered frame after the
/// caller's watermark or a wire-bounded page (`B6`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TopicReplayCompleteness {
    /// Every buffered frame strictly after `after_sequence` is included in `replayed`.
    ///
    /// Publications still on their way out, and those after them, are not
    /// buffered yet: a later query finds them.
    Complete,
    /// Additional buffered frames remain; issue another query with
    /// `after_sequence = Some(resume_after_sequence)` to fetch the next page.
    Page {
        /// Highest sequence number included in `replayed`.
        resume_after_sequence: u64,
    },
    /// The next buffered frame breaks a wire limit even in a reply of its own, so `replayed`
    /// holds at most the frames up to `sequence` of other publishers, and nothing was
    /// skipped. A caller that accepts losing this frame resumes with
    /// `after_sequence = Some(sequence)`.
    OversizedFrame {
        /// Sequence number of the frame that cannot be replayed.
        sequence: u64,
    },
    /// Frames after `after_sequence` were published and are no longer
    /// buffered, so `replayed` holds at most the frames below `floor` of other
    /// publishers. A caller that accepts losing them resumes with
    /// `after_sequence = Some(floor - 1)`.
    Truncated {
        /// Every frame below this sequence has left the publisher's buffer.
        floor: u64,
    },
}

impl TopicReplayCompleteness {
    /// The sequence a caller resumes after to fetch what this reply left out.
    const fn resume_after(self) -> Option<u64> {
        match self {
            Self::Complete => None,
            Self::Page {
                resume_after_sequence: sequence,
            }
            | Self::OversizedFrame { sequence } => Some(sequence),
            Self::Truncated { floor } => floor.checked_sub(1),
        }
    }
}

/// A publisher named on the wire, whose node the reply or request already states.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct WirePublisherActor {
    controller: Box<str>,
    name: Box<str>,
}

/// Why a publisher named on the wire was refused.
#[derive(Debug, thiserror::Error)]
enum PublisherActorError {
    #[error("the controller of a topic publisher is no identifier")]
    Controller(#[source] <PrincipalAid as TryFrom<&'static str>>::Error),
    #[error("the name of a topic publisher is no actor name: {0:?}")]
    Name(IdentityNameError),
}

/// One actor that publishes on the topic of an admission request or reply.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "WirePublisherActor", into = "WirePublisherActor")]
struct PublisherActor(ScopedActorId);

impl TryFrom<WirePublisherActor> for PublisherActor {
    type Error = PublisherActorError;

    fn try_from(wire: WirePublisherActor) -> Result<Self, Self::Error> {
        Ok(Self(ScopedActorId {
            controller: PrincipalAid::try_from(&*wire.controller)
                .map_err(PublisherActorError::Controller)?,
            name: ActorName::try_from(wire.name).map_err(PublisherActorError::Name)?,
        }))
    }
}

impl From<PublisherActor> for WirePublisherActor {
    fn from(PublisherActor(actor): PublisherActor) -> Self {
        Self {
            controller: actor.controller.to_qb64().into(),
            name: actor.name.as_str().into(),
        }
    }
}

/// The publishing session whose buffered frames a topic admission reply
/// carries (`B6`).
///
/// A replayed frame carries its sequence and payload only. The publisher
/// node signs the whole reply, so a subscriber that verified the reply holds
/// the metadata that session's live publications carry, and rebuilds each
/// replayed frame's [`TopicPublicationBinding`] from it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicPublisherMeta {
    session: WireTopicPublication,
    /// The other actors of the node that keep a replay history of the topic, each of which
    /// is asked separately.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    siblings: Vec<PublisherActor>,
}

impl TopicPublisherMeta {
    /// Describe the session `publication` belongs to; its own sequence is
    /// never read back.
    pub(super) fn of(publication: &TopicPublicationBinding) -> Self {
        Self {
            session: WireTopicPublication::from(publication),
            siblings: Vec::new(),
        }
    }

    /// Name the `publishers` besides this one.
    fn beside(self, publishers: &[Arc<TopicPublisherInner>], own: &ScopedActorId) -> Self {
        Self {
            siblings: publishers
                .iter()
                .map(|publisher| publisher.actor())
                .filter(|actor| *actor != own)
                .cloned()
                .map(PublisherActor)
                .collect(),
            ..self
        }
    }

    /// Whether `publication` is one of this session's:
    /// [the same session](TopicPublicationBinding::same_session) in
    /// deployment, tenant, topic, contract, schema version, publisher and
    /// epoch.
    ///
    /// The authority a publication carries (grant issuer, revision and
    /// expiry) is its own: this reply states the session's authority when it
    /// was signed, which a publication sent earlier or later need not share.
    #[must_use]
    pub fn publishes(&self, publication: &TopicPublicationBinding) -> bool {
        self.session()
            .is_ok_and(|session| session.same_session(publication))
    }

    /// The validated metadata this session's publications carried when the
    /// reply was signed. Its sequence names no publication.
    pub(super) fn session(&self) -> Result<TopicPublicationBinding, TopicCodecError> {
        self.session.clone().into_binding()
    }

    /// The validated metadata of `frame`: what this session's publications
    /// carried when the reply was signed, under `frame`'s sequence.
    ///
    /// # Errors
    /// Returns the first field the publisher sent that fails validation, or
    /// [`TopicCodecError::ExhaustedSequence`] for a frame at `u64::MAX`.
    pub fn binding(
        &self,
        frame: &TopicReplayedFrame,
    ) -> Result<TopicPublicationBinding, TopicCodecError> {
        if frame.sequence == u64::MAX {
            return Err(TopicCodecError::ExhaustedSequence);
        }
        let mut binding = self.session()?;
        binding.sequence = frame.sequence;
        Ok(binding)
    }
}

/// Verified response from a publisher/router topic admission & replay query (`B6`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicSubscriptionAdmission {
    /// Authorized topic name.
    pub topic: String,
    /// Buffered replay frames strictly after the requested sequence watermark.
    pub replayed: Vec<TopicReplayedFrame>,
    /// Whether `replayed` exhausts the publisher's current buffer or requires pagination.
    pub completeness: TopicReplayCompleteness,
    /// The session that published `replayed`; `None` from a publisher that
    /// predates this field, and when several actors of the node publish on the topic.
    /// Each of those counts its own sequences, so `replayed` may then repeat one.
    #[serde(default)]
    pub publisher: Option<TopicPublisherMeta>,
}

/// A verified admission reply beside the evidence its publisher node signed
/// it under.
pub(super) struct SignedTopicAdmission {
    pub(super) admission: TopicSubscriptionAdmission,
    pub(super) evidence: Arc<EvidenceClaims>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WireTopicAdmissionRequest {
    topic: String,
    after_sequence: Option<u64>,
    /// The one publisher asked for its frames. Without it any of the node's answers, and
    /// names the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publisher: Option<PublisherActor>,
}

/// Which buffered frames of a topic a query asks for.
#[derive(Clone, Copy)]
pub(super) struct ReplayQuery<'a> {
    pub(super) topic: &'a TopicName,
    /// `None` for whichever publisher of the node answers.
    pub(super) actor: Option<&'a ScopedActorId>,
    pub(super) after_sequence: Option<u64>,
}

/// Combine what several publishers replayed after one sequence.
///
/// The caller resumes all of them after one sequence as well. The frames past the publisher
/// that is furthest behind therefore wait for the next query, which finds them again.
fn merge_replays(
    first: TopicSubscriptionAdmission,
    others: Vec<TopicSubscriptionAdmission>,
) -> TopicSubscriptionAdmission {
    if others.is_empty() {
        return first;
    }
    let topic = first.topic.clone();
    let pages: Vec<_> = core::iter::once(first).chain(others).collect();
    let furthest_behind = pages
        .iter()
        .filter_map(|page| Some((page.completeness.resume_after()?, page.completeness)))
        // Of two that stopped at one sequence, the one that lost a frame there is reported.
        .min_by_key(|(reached, stopped)| {
            (
                *reached,
                matches!(stopped, TopicReplayCompleteness::Page { .. }),
            )
        });
    let mut replayed: Vec<_> = pages
        .into_iter()
        .flat_map(|page| page.replayed)
        .filter(|frame| furthest_behind.is_none_or(|(reached, _)| frame.sequence <= reached))
        .collect();
    replayed.sort_by_key(|frame| frame.sequence);
    TopicSubscriptionAdmission {
        topic,
        replayed,
        completeness: furthest_behind
            .map_or(TopicReplayCompleteness::Complete, |(_, stopped)| stopped),
        publisher: None,
    }
}

/// Deterministic, collision-free single-segment protocol name for one topic's
/// publisher/router subscriber-admission gate.
pub(super) fn topic_admission_protocol_str(topic: &TopicName) -> String {
    let digest = Sha256::digest(topic.as_str().as_bytes());
    let mut name = String::from("topic-sub-");
    for byte in &digest[..8] {
        let _written = write!(&mut name, "{byte:02x}");
    }
    name
}

pub(super) fn topic_admission_protocol(
    topic: &TopicName,
) -> Result<ProtocolName, crate::ports::identity::IdentityNameError> {
    ProtocolName::try_from(Box::<str>::from(topic_admission_protocol_str(topic)))
}

pub(super) fn topic_admission_key(
    node: &NodeAid,
    topic: &TopicName,
) -> Result<QueryKey, key::Error> {
    let protocol = topic_admission_protocol_str(topic);
    QueryKey::try_from(format!(
        "{TOPIC_ADMISSION_PREFIX}/{}/topic-sub/{protocol}",
        node.to_qb64()
    ))
}

/// Answer one inbound signed topic-subscribe / replay query on the publisher
/// boundary (`B6`), delegating all wire, routing, proof, replay, and
/// [`MeshIdentity::authorize_topic_subscribe`] verification to [`Mesh::admit_topic_subscription`].
///
/// Every publisher of the topic on this node has such a gate, and the one that admits the
/// request answers for whichever publisher it names.
pub(super) async fn answer_topic_admission_query<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    gate: &TopicPublisherInner,
    gate_protocol: &ProtocolName,
    retained: Charged<Query>,
) {
    let session = gate.session(mesh);
    let topic = &session.topic;
    let query = &retained.original;
    let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
        return;
    };
    let limits = mesh.limits_ref();
    if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
        return;
    }
    let (protected, proof_bytes) = (payload.to_bytes(), proof.to_bytes());
    let Ok(admission) = mesh
        .admit_topic_subscription(&protected, &proof_bytes, gate_protocol, topic)
        .await
    else {
        return;
    };
    let (binding, call) = match admission {
        Admission::Denied { binding, denial } => {
            send_signed_denial(mesh, query, &binding, denial).await;
            return;
        }
        Admission::Call { binding, call, .. } => (binding, call),
    };
    let InboundPayload::Json(raw_args) = call.arguments else {
        return;
    };
    let Ok(arguments) = serde_json::from_value::<WireTopicAdmissionRequest>(raw_args) else {
        return;
    };
    if arguments.topic != topic.as_str() {
        return;
    }
    let publishers = mesh.replaying_publishers(topic);
    let (publisher, replay) = match &arguments.publisher {
        None => (
            TopicPublisherMeta::of(&session).beside(&publishers, gate.actor()),
            gate.replay(),
        ),
        Some(PublisherActor(asked)) if asked == gate.actor() => {
            (TopicPublisherMeta::of(&session), gate.replay())
        }
        Some(PublisherActor(asked)) => {
            let Some(sibling) = publishers
                .iter()
                .find(|publisher| publisher.actor() == asked)
            else {
                return;
            };
            (
                TopicPublisherMeta::of(&sibling.session(mesh)),
                sibling.replay(),
            )
        }
    };
    let page = replay.map_or(Ok(Vec::new()), |ring| {
        ring.page(arguments.after_sequence, limits.input_bytes.get())
    });
    let fitted = match page {
        Ok(candidates) => fit_paginated_admission_reply(&publisher, &binding, &candidates, limits),
        Err(ReplayTruncated { floor }) => encode_admission_reply(
            &publisher,
            &binding,
            &[],
            TopicReplayCompleteness::Truncated { floor },
            limits,
        ),
    };
    let Some(reply_bytes) = fitted else {
        return;
    };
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

/// Encode one admission reply, or `None` when it breaks a limit the receiver
/// checks.
fn encode_admission_reply(
    publisher: &TopicPublisherMeta,
    binding: &RequestBinding,
    replayed: &[TopicReplayedFrame],
    completeness: TopicReplayCompleteness,
    limits: &json::Limits,
) -> Option<Vec<u8>> {
    let reply = TopicSubscriptionAdmission {
        topic: publisher.session.topic().to_owned(),
        replayed: replayed.to_vec(),
        completeness,
        publisher: Some(publisher.clone()),
    };
    envelope::encode_reply(binding, &reply)
        .ok()
        .filter(|encoded| json::check(encoded, &[], limits).is_ok())
}

fn fit_paginated_admission_reply(
    publisher: &TopicPublisherMeta,
    binding: &RequestBinding,
    candidates: &[TopicReplayedFrame],
    limits: &json::Limits,
) -> Option<Vec<u8>> {
    // Greedily estimate how many candidate frames can fit within `input_bytes`
    // (reserving 768 bytes for reply envelope headers) and step down if the exact
    // encoding breaks any limit the receiver checks. A payload travels as one string,
    // so it can break `token_bytes` in a reply that is small enough.
    let payload_budget = limits.input_bytes.get().saturating_sub(768);
    let mut running_bytes = 0usize;
    let mut take_count = 0usize;
    for frame in candidates {
        let estimated = frame.payload_json.len().saturating_add(64);
        if take_count > 0 && running_bytes.saturating_add(estimated) > payload_budget {
            break;
        }
        running_bytes = running_bytes.saturating_add(estimated);
        take_count += 1;
        if running_bytes >= payload_budget {
            break;
        }
    }

    loop {
        let replayed = &candidates[..take_count];
        let completeness = match (replayed.last(), candidates.get(take_count)) {
            (_, None) => TopicReplayCompleteness::Complete,
            (Some(last), Some(_)) => TopicReplayCompleteness::Page {
                resume_after_sequence: last.sequence,
            },
            (None, Some(oversized)) => TopicReplayCompleteness::OversizedFrame {
                sequence: oversized.sequence,
            },
        };
        let encoded = encode_admission_reply(publisher, binding, replayed, completeness, limits);
        if encoded.is_some() {
            return encoded;
        }
        if take_count == 0 {
            return None;
        }
        take_count /= 2;
    }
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
    ) -> Result<RuntimeSessionId, RemoteCallError> {
        let route = node_key(publisher)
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

    fn build_topic_admission_binding(
        &self,
        publisher: &NodeAid,
        host_runtime: RuntimeSessionId,
        topic: &TopicName,
        gate_protocol: ProtocolName,
    ) -> Result<RequestBinding, RemoteCallError> {
        let identity = self.identity_ref();
        let sequence = self
            .issue(&host_runtime)
            .map_err(|exhausted| RemoteCallError::Refused(RemoteRefusal::Sequence(exhausted)))?;
        let Ok(actor_name) = ActorName::try_from(Box::<str>::from(gate_protocol.as_str())) else {
            return Err(RemoteCallError::Refused(RemoteRefusal::Key(
                key::Error::ReservedCharacter,
            )));
        };
        let Ok(operation_name) =
            OperationName::try_from(Box::<str>::from(TOPIC_ADMISSION_OPERATION))
        else {
            return Err(RemoteCallError::Refused(RemoteRefusal::Key(
                key::Error::ReservedCharacter,
            )));
        };
        Ok(RequestBinding {
            deployment: identity.deployment().clone(),
            target: ActorHost {
                node: publisher.clone(),
                runtime: host_runtime,
                generation: 0,
            },
            scope: RequestScope {
                tenant: identity.tenant().clone(),
                actor: ScopedActorId {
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
        })
    }

    /// Send a signed topic subscription admission & replay query to `publisher`
    /// (`B6`), evaluated on the publisher boundary through
    /// [`MeshIdentity::authorize_topic_subscribe`].
    ///
    /// Where several actors of that node publish on `topic`, each is asked in turn within
    /// `timeout`, and the reply combines their frames.
    pub(crate) async fn request_topic_subscription_admission(
        self: &Arc<Self>,
        publisher: &NodeAid,
        topic: &TopicName,
        after_sequence: Option<u64>,
        timeout: Duration,
    ) -> Result<TopicSubscriptionAdmission, RemoteCallError> {
        let deadline = bounded_deadline(timeout);
        let any = ReplayQuery {
            topic,
            actor: None,
            after_sequence,
        };
        let mut first = self
            .request_signed_topic_admission(publisher, any, timeout)
            .await?
            .admission;
        let siblings = first
            .publisher
            .as_mut()
            .map(|answering| core::mem::take(&mut answering.siblings))
            .unwrap_or_default();
        let mut others = Vec::with_capacity(siblings.len());
        for PublisherActor(sibling) in &siblings {
            let query = ReplayQuery {
                actor: Some(sibling),
                ..any
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            others.push(
                self.request_signed_topic_admission(publisher, query, remaining)
                    .await?
                    .admission,
            );
        }
        Ok(merge_replays(first, others))
    }

    /// One query of [`Self::request_topic_subscription_admission`], keeping the evidence
    /// `publisher` signed its reply under.
    pub(super) async fn request_signed_topic_admission(
        self: &Arc<Self>,
        publisher: &NodeAid,
        query: ReplayQuery<'_>,
        timeout: Duration,
    ) -> Result<SignedTopicAdmission, RemoteCallError> {
        let ReplayQuery {
            topic,
            actor,
            after_sequence,
        } = query;
        if !self.assurance_matches() {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        let identity = self.identity_ref();
        let Ok(gate_protocol) = topic_admission_protocol(topic) else {
            return Err(RemoteCallError::Refused(RemoteRefusal::Key(
                key::Error::ReservedCharacter,
            )));
        };
        let send_key = topic_admission_key(publisher, topic)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let host_runtime = self
            .resolve_peer_runtime_for_topic_gate(publisher, timeout)
            .await?;
        let binding =
            self.build_topic_admission_binding(publisher, host_runtime, topic, gate_protocol)?;
        let request = WireTopicAdmissionRequest {
            topic: topic.as_str().to_owned(),
            after_sequence,
            publisher: actor.cloned().map(PublisherActor),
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
            .map_err(|cause| RemoteCallError::Protection(SharedError::new(cause)))?;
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
            let Ok(Ok(reply)) = timeout_at(deadline, replies.recv_async()).await else {
                return Err(RemoteCallError::Uncertain(last_uncertainty));
            };
            match self.verify_reply_sample(&binding, &reply).await {
                Ok(verified) => match verified.kind {
                    VerifiedReplyKind::Denial(denial) => {
                        return Err(RemoteCallError::Denied(denial));
                    }
                    VerifiedReplyKind::Reply => {
                        let admission: TopicSubscriptionAdmission =
                            envelope::decode_reply(&verified.protected, &binding).map_err(
                                |cause| {
                                    RemoteCallError::Uncertain(RemoteUncertainty::Envelope(cause))
                                },
                            )?;
                        return Ok(SignedTopicAdmission {
                            admission,
                            evidence: verified.claims,
                        });
                    }
                },
                Err(uncertainty) => {
                    last_uncertainty = uncertainty;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use super::super::tests::{session, subscribe_binding};
    use super::*;

    const REPLY_BYTES: usize = 2_048;

    fn limited(input_bytes: usize, token_bytes: usize) -> json::Limits {
        json::Limits {
            input_bytes: NonZeroUsize::new(input_bytes).expect("positive input bytes"),
            token_bytes: NonZeroUsize::new(token_bytes).expect("positive token bytes"),
            ..json::Limits::standard()
        }
    }

    fn frame(sequence: u64, payload_bytes: usize) -> TopicReplayedFrame {
        TopicReplayedFrame {
            sequence,
            payload_json: format!("\"{}\"", "x".repeat(payload_bytes)).into_boxed_str(),
        }
    }

    fn fit(frames: &[TopicReplayedFrame], limits: &json::Limits) -> TopicSubscriptionAdmission {
        let binding = subscribe_binding("subscriber-rt");
        let publisher = TopicPublisherMeta::of(&session());
        let encoded = fit_paginated_admission_reply(&publisher, &binding, frames, limits)
            .expect("the reply envelope fits");
        json::check(&encoded, &[], limits).expect("the receiver accepts the reply");
        envelope::decode_reply(&encoded, &binding).expect("the reply decodes")
    }

    #[test]
    fn an_oversized_next_frame_is_reported_and_never_skipped() {
        let limits = limited(REPLY_BYTES, REPLY_BYTES);
        let frames = [frame(6, 16), frame(7, REPLY_BYTES), frame(8, 16)];
        // Frames before it are delivered first, and then the next query meets it.
        let page = fit(&frames, &limits);
        assert_eq!(page.replayed, frames[..1]);
        assert_eq!(
            page.completeness,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 6
            }
        );
        // The answer is the same whether or not another frame follows it.
        for remaining in [&frames[1..], &frames[1..2]] {
            assert_eq!(
                fit(remaining, &limits),
                TopicSubscriptionAdmission {
                    topic: "events/orders".to_owned(),
                    replayed: Vec::new(),
                    completeness: TopicReplayCompleteness::OversizedFrame { sequence: 7 },
                    publisher: Some(TopicPublisherMeta::of(&session())),
                }
            );
        }
    }

    #[test]
    fn a_frame_beyond_the_token_limit_is_reported_and_never_dropped() {
        const TOKEN_BYTES: usize = 128;
        let limits = limited(REPLY_BYTES, TOKEN_BYTES);
        // The quotes around the text are part of the token.
        let frames = [
            frame(1, TOKEN_BYTES - 2),
            frame(2, TOKEN_BYTES - 1),
            frame(3, 16),
        ];
        let complete = fit(&frames[..1], &limits);
        assert_eq!(complete.replayed, frames[..1]);
        assert_eq!(complete.completeness, TopicReplayCompleteness::Complete);

        let page = fit(&frames, &limits);
        assert_eq!(page.replayed, frames[..1]);
        assert_eq!(
            page.completeness,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 1
            }
        );
        let refused = fit(&frames[1..], &limits);
        assert_eq!(refused.replayed, []);
        assert_eq!(
            refused.completeness,
            TopicReplayCompleteness::OversizedFrame { sequence: 2 }
        );
    }

    #[test]
    fn a_reply_without_oversized_frames_stays_complete() {
        let limits = limited(REPLY_BYTES, REPLY_BYTES);
        let frames = [frame(1, 16), frame(2, 16)];
        let complete = fit(&frames, &limits);
        assert_eq!(complete.replayed, frames);
        assert_eq!(complete.completeness, TopicReplayCompleteness::Complete);

        let empty = fit(&[], &limits);
        assert_eq!(empty.replayed, []);
        assert_eq!(empty.completeness, TopicReplayCompleteness::Complete);
    }

    #[test]
    fn a_truncated_history_is_reported_with_its_floor_and_no_frames() {
        let binding = subscribe_binding("subscriber-rt");
        let publisher = TopicPublisherMeta::of(&session());
        let encoded = encode_admission_reply(
            &publisher,
            &binding,
            &[],
            TopicReplayCompleteness::Truncated { floor: 3 },
            &limited(REPLY_BYTES, REPLY_BYTES),
        )
        .expect("the reply envelope fits");
        let decoded: TopicSubscriptionAdmission =
            envelope::decode_reply(&encoded, &binding).expect("the reply decodes");
        assert_eq!(
            decoded,
            TopicSubscriptionAdmission {
                topic: "events/orders".to_owned(),
                replayed: Vec::new(),
                completeness: TopicReplayCompleteness::Truncated { floor: 3 },
                publisher: Some(publisher),
            }
        );
    }

    #[test]
    fn no_reply_is_fabricated_when_even_the_envelope_does_not_fit() {
        let binding = subscribe_binding("subscriber-rt");
        let oversized = frame(7, REPLY_BYTES);
        assert_eq!(
            fit_paginated_admission_reply(
                &TopicPublisherMeta::of(&session()),
                &binding,
                &[oversized],
                &limited(64, REPLY_BYTES)
            ),
            None
        );
    }

    fn replayed(
        sequences: impl IntoIterator<Item = u64>,
        completeness: TopicReplayCompleteness,
    ) -> TopicSubscriptionAdmission {
        TopicSubscriptionAdmission {
            topic: "events/orders".to_owned(),
            replayed: sequences
                .into_iter()
                .map(|sequence| frame(sequence, 16))
                .collect(),
            completeness,
            publisher: Some(TopicPublisherMeta::of(&session())),
        }
    }

    #[test]
    fn a_merged_replay_ends_where_the_publisher_furthest_behind_does() {
        const PAGE: TopicReplayCompleteness = TopicReplayCompleteness::Page {
            resume_after_sequence: 2,
        };
        for (stopped, own, kept) in [
            (
                TopicReplayCompleteness::Complete,
                vec![1, 2],
                vec![0, 1, 1, 2, 2, 3],
            ),
            (PAGE, vec![1, 2], vec![0, 1, 1, 2, 2]),
            (
                TopicReplayCompleteness::OversizedFrame { sequence: 2 },
                vec![],
                vec![0, 1, 2],
            ),
            (
                TopicReplayCompleteness::Truncated { floor: 3 },
                vec![],
                vec![0, 1, 2],
            ),
        ] {
            let merged = merge_replays(
                replayed(own, stopped),
                vec![replayed(0..=3, TopicReplayCompleteness::Complete)],
            );
            let sequences: Vec<_> = merged.replayed.iter().map(|held| held.sequence).collect();
            assert_eq!(sequences, kept);
            assert_eq!(merged.completeness, stopped);
            assert_eq!(merged.publisher, None);
        }
        // A frame lost at the sequence where another publisher's page ends is still reported.
        let lost = TopicReplayCompleteness::OversizedFrame { sequence: 2 };
        let merged = merge_replays(replayed(0..=2, PAGE), vec![replayed([], lost)]);
        assert_eq!(merged.completeness, lost);
    }

    #[test]
    fn a_reply_names_the_session_each_replayed_frame_belongs_to() {
        let limits = limited(REPLY_BYTES, REPLY_BYTES);
        let frames = [frame(5, 16), frame(6, 16)];
        let publisher = fit(&frames, &limits)
            .publisher
            .expect("the reply carries its publishing session");

        for replayed in &frames {
            assert_eq!(
                publisher.binding(replayed).expect("the session validates"),
                TopicPublicationBinding {
                    sequence: replayed.sequence,
                    ..session()
                }
            );
        }
        assert!(matches!(
            publisher.binding(&frame(u64::MAX, 16)),
            Err(TopicCodecError::ExhaustedSequence)
        ));
    }

    #[test]
    fn a_reply_from_a_publisher_without_session_metadata_still_decodes() {
        #[derive(Serialize)]
        struct EarlierAdmission {
            topic: String,
            replayed: Vec<TopicReplayedFrame>,
            completeness: TopicReplayCompleteness,
        }

        let binding = subscribe_binding("subscriber-rt");
        let encoded = envelope::encode_reply(
            &binding,
            &EarlierAdmission {
                topic: "events/orders".to_owned(),
                replayed: vec![frame(4, 16)],
                completeness: TopicReplayCompleteness::Complete,
            },
        )
        .expect("the earlier reply encodes");
        let decoded: TopicSubscriptionAdmission =
            envelope::decode_reply(&encoded, &binding).expect("the earlier reply decodes");
        assert_eq!(
            decoded,
            TopicSubscriptionAdmission {
                topic: "events/orders".to_owned(),
                replayed: vec![frame(4, 16)],
                completeness: TopicReplayCompleteness::Complete,
                publisher: None,
            }
        );
    }
}
