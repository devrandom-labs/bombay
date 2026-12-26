//! The automatic mTLS mesh, with `remote`.
//!
//! The identity provider owns keys and proofs. The mesh owns route keys, the
//! protected envelope, replay windows and the classification of every call
//! outcome, keeping uncertainty explicit.

mod binary_envelope;
mod envelope;
mod exposure;
mod forwarding;
mod ingress;
mod mesh;
pub(crate) mod network;
mod outbox;
mod peer_discovery;
mod peer_subscriptions;
mod placement;
mod query_execution;
mod session;
mod startup;
mod topic;

pub use binary_envelope::{BinaryWireError, WireEncoding};
pub use envelope::{EnvelopeError, request_binding};
pub(crate) use forwarding::ForwardingMode;
pub use forwarding::{DEFAULT_DISCOVERY_TIMEOUT, ForwardingConfig, ForwardingConfigError};
pub use mesh::{
    CallOutput, DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, EndpointSelectionReport,
    EvictionReport, HIGH_ASSURANCE_MESH_WIRE_LIMITS, InboundCall, MeshCloseError, MeshControl,
    MeshControlError, MeshIdentity, MeshStartupError, MeshWireLimits, RemoteCallError,
    RemoteRefusal, RemoteUncertainty, TopicSubscriberEvictionReport,
};
pub(crate) use mesh::{Exposure, Mesh, Responder, ResponderFailure, actor_key};
#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use mesh::{Retaining, RouteCompleteness, retaining};
pub use network::{
    ConnectEndpoints, ConnectStrategy, ConnectionEndpoints, CredentialSource, LinkKeepAlive,
    LinkKeepAliveError, Network, NetworkLayout, NetworkLayoutKind, WireProfile,
};
pub use outbox::{
    InboundOutboxDelivery, OUTBOX_WIRE_SCHEMA_VERSION, OutboxDeliveryOutcome, OutboxExposure,
    OutboxPeerResolver, OutboxResponder, OutboxRouteError, OutboxTransportConfigError,
    ResolvedOutboxPeer, ZenohOutboxError, ZenohOutboxTransport, outbox_key, outbox_protocol_name,
};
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
pub(crate) use topic::{
    CheckpointCommit, DeferredTopicGate, TopicSubscriberOpenRequest, commit_advance,
};
pub use topic::{
    NoCheckpoint, TopicCapabilityService, TopicCheckpointCommitError, TopicDelivery,
    TopicHealingLimits, TopicMatchError, TopicPublishError, TopicPublisher, TopicPublisherMeta,
    TopicPullSource, TopicRecv, TopicReplayCompleteness, TopicReplayError, TopicReplayedFrame,
    TopicSubscribeError, TopicSubscriber, TopicSubscriberMatch, TopicSubscriptionAdmission,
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
    OperationPermission, RevocationFloorState, RouteCache, RouteCacheConfig, RouteResolution,
    RouteTime, RouteUpdate, WithdrawalUpdate,
};
pub use crate::ports::topic::{
    InMemoryTopicCheckpoints, InMemoryTopicCheckpointsConfig, MAX_TOPIC_NAME_BYTES,
    MAX_TOPIC_REPLAY_CAPACITY, PublishTopicEffect, PublisherKey, SubscribeTopicEffect,
    SubscriberOverflowNotice, SubscriberOverflowPolicy, TopicAuthorityRequest, TopicCheckpoint,
    TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation, TopicCheckpointKey,
    TopicCheckpointPort, TopicCheckpointRevisionState, TopicCheckpointScope, TopicConfigError,
    TopicContract, TopicEffectDelivery, TopicEffectEvent, TopicName, TopicOperation,
    TopicProvenanceConfig, TopicProvenanceTracker, TopicPublicationBinding, TopicPublishReceipt,
    TopicPublishRefusal, TopicPublishUncertainty, TopicPublisherConfig, TopicPublisherId,
    TopicReplayCapacity, TopicReplayCapacityError, TopicSequenceProvenance, TopicSubscribeRefusal,
    TopicSubscribeUncertainty, TopicSubscriberConfig, TopicSubscriberGate, TopicSubscriptionEnd,
    TopicSubscriptionId, TopicSubscriptionReceipt, TopicUnsubscribeReceipt,
    TopicUnsubscribeRefusal, TopicUnsubscribeUncertainty, UnsubscribeTopicEffect,
};

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_key_support/cases.rs"]
mod key_cases;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_parity/mod.rs"]
mod parity;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_query_sim/mod.rs"]
mod query_sim;
