//! The automatic mesh over mutual TLS 1.3, with `remote`.
//!
//! The identity provider owns keys and proofs. The mesh owns route keys, the
//! protected envelope, replay windows and the classification of every call
//! outcome, keeping uncertainty explicit.

mod binary_envelope;
mod boot;
mod dial;
mod envelope;
mod exposure;
mod forwarding;
mod ingress;
mod job;
mod keys;
mod mesh;
pub(crate) mod network;
mod outbound;
mod peer_discovery;
mod peer_subscriptions;
mod placement;
mod query_execution;
mod session;
mod startup;
mod tls;
mod topic;

pub use binary_envelope::{BinaryWireError, WireEncoding};
pub use dial::DialError;
pub use envelope::{EnvelopeError, request_binding};
pub(crate) use exposure::{ExposedProtocol, ExposureReach, PendingExposure};
pub(crate) use forwarding::ForwardingMode;
pub use forwarding::{DEFAULT_DISCOVERY_TIMEOUT, ForwardingConfig, ForwardingConfigError};
pub use job::{
    InboundJobDelivery, JOB_WIRE_SCHEMA_VERSION, JobDeliveryOutcome, JobExposure, JobPeerResolver,
    JobResponder, JobRouteError, JobTransportConfigError, ResolvedJobPeer, ZenohJobError,
    ZenohJobTransport, job_key, job_protocol_name,
};
pub use mesh::{
    CallOutput, DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, EndpointSelectionReport,
    EvictionReport, HIGH_ASSURANCE_MESH_WIRE_LIMITS, InboundCall, MeshCloseError, MeshControl,
    MeshControlError, MeshIdentity, MeshStartupError, MeshWireLimits, RemoteCallError,
    RemoteRefusal, RemoteUncertainty, TopicSubscriberEvictionReport,
};
pub(crate) use mesh::{Exposure, Mesh, Responder, ResponderFailure};
#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use mesh::{Retaining, RouteCompleteness, retaining};
pub use network::{
    ConnectEndpoints, ConnectStrategy, ConnectionEndpoints, DEFAULT_MAX_DIALED_SESSIONS,
    LinkKeepAlive, LinkKeepAliveError, MeshAdmission, Network, NetworkLayout, NetworkLayoutKind,
    WireProfile,
};
pub use outbound::CarrierRotationError;
pub(crate) use outbound::{OutboundMesh, OutboundMeshPool};
pub use peer_discovery::DEFAULT_DISCOVERY_TTL_MILLIS;
#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use peer_discovery::DiscoveryPublication;
pub use placement::{
    ControllerAuthorityFallback, DiscoveryPublishPhase, PlacedMeshConfig, PlacedMeshControl,
    PlacedMeshControlError, PlacedMeshIdentity, PlacedProtocolBinding, PlacedSessionEnd,
    PlacementViewConfig, StartupPlacementMode, UnreleasedClaim,
};
pub(crate) use query_execution::OperationPolicy;
pub use query_execution::{
    FanOutCaller, FanOutOptionsError, FanOutReadOptions, FanOutReadOutcome, PeerReadFailure,
    RemoteCaller,
};
pub(crate) use session::TransportSession;
pub use startup::TransportStartupError;
pub use tls::{CarrierError, CarrierRefusal};
pub(crate) use topic::{
    CheckpointCommit, DeferredTopicGate, TopicSubscriberOpenRequest, commit_advance,
};
pub use topic::{
    NoCheckpoint, TopicCapabilityService, TopicCheckpointCommitError, TopicDelivery,
    TopicHealingLimits, TopicMatchError, TopicPublishError, TopicPublisher, TopicPublisherMeta,
    TopicPullSource, TopicRecv, TopicReplayCompleteness, TopicReplayError, TopicReplayedFrame,
    TopicSubscribeError, TopicSubscriber, TopicSubscriberMatch, TopicSubscriptionAdmission,
};

pub use crate::domain::auth::{
    AidSignature, AidSignatureRefusal, BOMBAY_TLS_BINDING_OID, BindingScope, LinkExpectation,
    LinkObservation, MAX_CLOCK_LEAD_MILLIS, MAX_TRANSPORT_BINDING_BYTES, MeshAdmissionGrant,
    TransportBindingCodecError, TransportBindingProof, TransportBindingRefusal, tls_spki_digest,
};
pub use crate::domain::wire::query::{
    AcceptedMilestone, AcceptedReplyFrame, CollectedCommand, CollectedFanOut, CollectedQuery,
    CollectedRead, CollectionCompleteness, CollectorDecision, CommandExpectedEpoch,
    CommittedFraming, CommittedReplyFrame, DecodedReplyFrame, DuplicateResponderPolicy,
    ExpectedEpoch, FanOutCollector, FanOutDecision, FanOutTargetPolicy, MilestoneMode,
    OperationMutability, OverloadedReplyFrame, OwnedResponderAuthority, OwnershipEpoch,
    PeerFanOutOutcome, QueryCodecError, QueryCollectionError, QueryFinishError, QueryKind,
    QueryLimits, QueryRefusal, QueryTargetPolicy, QueryWireDirective, QueryWireKind,
    ReadConsolidation, ReplyCollector, ReplyConsolidationPolicy, ReplyMilestoneKind,
    ReplyObservation, ResponderDenial, ResponderGrantAuthority, ResponderGrantRefusal,
    ResponderIdentity, ResponderKey, ResponderReply, StreamTermination, VerifiedReplyFrame,
    WireExpectedEpoch, WireQueryDirective, WireResponderGrant, decode_query_directive,
    decode_reply_frame, decode_responder_grant, encode_query_directive, encode_responder_grant,
    verify_denial_responder_grant, verify_responder_grant,
};
pub use crate::domain::wire::{discovery, json, key, query, topic as topic_wire};
pub use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementVersion, AdvertisementWithdrawal, AuthorityFloor,
    AuthorityRevision, AuthorizationDenial, AuthorizationRefusal, CallContext,
    CompatibilityRefusal, CompatibilityRequirement, DeploymentId, DirectRoute, DiscoveryEpoch,
    ForwardingHop, ForwardingLimits, ForwardingProvenance, ForwardingRefusal, ForwardingSupport,
    HostingGrant, IdentityStartupError, IssuerAuthority, NodeAdvertisement, NodeAid,
    OperationPermission, RevocationFloorState, RevocationView, RouteCache, RouteCacheConfig,
    RouteResolution, RouteTime, RouteUpdate, WithdrawalUpdate,
};
pub use crate::ports::topic::{
    MAX_TOPIC_NAME_BYTES, MAX_TOPIC_REPLAY_CAPACITY, PublishTopicEffect, PublisherKey,
    SubscribeTopicEffect, SubscriberOverflowNotice, SubscriberOverflowPolicy,
    TopicAuthorityRequest, TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError,
    TopicCheckpointExpectation, TopicCheckpointKey, TopicCheckpointPort,
    TopicCheckpointRevisionState, TopicCheckpointScope, TopicConfigError, TopicContract,
    TopicEffectDelivery, TopicEffectEvent, TopicName, TopicOperation, TopicProvenanceConfig,
    TopicProvenanceTracker, TopicPublicationBinding, TopicPublishReceipt, TopicPublishRefusal,
    TopicPublishUncertainty, TopicPublisherConfig, TopicPublisherId, TopicReplayCapacity,
    TopicReplayCapacityError, TopicSequenceProvenance, TopicSubscribeRefusal,
    TopicSubscribeUncertainty, TopicSubscriberConfig, TopicSubscriberGate, TopicSubscriptionEnd,
    TopicSubscriptionId, TopicSubscriptionReceipt, TopicUnsubscribeReceipt,
    TopicUnsubscribeRefusal, TopicUnsubscribeUncertainty, UnsubscribeTopicEffect,
};

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_key_support/cases.rs"]
mod key_cases;

#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use keys::actor_key as test_actor_key;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_key_support/pooled.rs"]
pub(crate) mod test_pool;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_parity/mod.rs"]
mod parity;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_query_sim/mod.rs"]
mod query_sim;
