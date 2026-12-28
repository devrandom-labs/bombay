//! Bombay runtime core, built one ownership layer at a time.
//!
//! [`bombay_engine::Driver`] owns universal Behavior execution. Bombay keeps
//! lifecycle and local-launch plumbing private while exposing typed actor
//! references.
//!
//! # Panic strategy
//!
//! Caught Behavior fold panics preserve their original cause and surviving state
//! for asynchronous retirement. Drop does not join; cleanup needs a live,
//! cooperative host. Other unwinding cannot promise completed cleanup.
//! The runtime requires `panic = "unwind"`; abort destroys recoverable custody.

#![doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", env!("CARGO_PKG_README")))]

extern crate self as bombay;

#[cfg(panic = "abort")]
compile_error!(
    "bombay requires panic=unwind to classify actor panics and complete terminal retirement"
);

pub use crate::address::MailAddr;
pub use ::behavior;
pub use ::behavior_actors::StashRoute;
pub use ::behavior_actors::discovery::{
    PubSubLimit, PubSubLimits, Publication, PublicationId, SlowSubscriber,
};
pub use ::behavior_actors::routing::{
    Batch, BatchLimits, BatcherRejection, RateLimiterConfigError, RatePolicy,
};
pub use ::behavior_actors::{
    composition, diagnostic, discovery, lifecycle, operations, persistence, pool, proxy, routing,
    supervisor, time as timing, worker, workflow,
};
pub mod actors;
#[cfg(all(feature = "axum", not(any(target_os = "ios", target_os = "android"))))]
pub use crate::application::SignalServeError;
#[cfg(feature = "durable")]
pub use crate::application::durable_state::{
    DeferredDurableStateApp, DurableStateSlotKey, HasDurableState, HostedDurableState,
};
#[cfg(feature = "durable")]
pub use crate::application::job_queue::{
    DeferredJobQueueApp, HasJobQueue, HostedJobQueue, JobQueueRefusal, JobQueueSlotKey,
};
#[cfg(feature = "durable")]
pub use crate::application::projection::{
    DeferredProjectionApp, HasProjection, HostedProjection, ProjectionSlotKey,
};
#[cfg(feature = "durable")]
pub use crate::application::projection_sink::{
    DeferredProjectionSinkApp, HasProjectionSink, HostedProjectionSink, ProjectionSinkSlotKey,
};
pub use crate::application::runtime::{
    RuntimeBuildError, RuntimeConfig, RuntimeMode, RuntimeUnavailable, run, run_test,
    run_test_with, run_with, try_run, try_run_with, yield_now,
};
#[cfg(feature = "durable")]
pub use crate::application::saga::{DeferredSagaApp, HasSaga, HostedSaga, SagaSlotKey};
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub use crate::application::signal::{
    OsSignal, OsSignalError, OsSignalListener, ShutdownTrigger, SignalShutdown,
    SignalShutdownError, wait_for_shutdown_signal,
};
pub use crate::application::snapshot::{Snapshot, SnapshotReader, SnapshotWriter};
#[cfg(feature = "durable")]
pub use crate::application::state_table::{
    DeferredStateTableApp, HasStateTable, HostedStateTable, StateTableSlotKey,
};
#[cfg(feature = "durable")]
pub use crate::application::table_projection::{
    DeferredTableProjectionApp, HasProjectedTable, HasTableProjection, HostedTableProjection,
    ProjectedTableAt, StartedTableProjection, TableProjectionSlotKey,
};
pub use crate::application::{
    ActorAnswer, ActorContinuation, ActorInterface, ActorRef, ActorRegistration, Answer, App,
    AppLifecycle, AppSubsystem, ApplicationClient, ApplicationIdentity, ApplicationSender,
    BehaviorOf, BuiltApp, BuiltBy, CallReply, CastCalls, ClientTargetError, DefaultVirtualFactory,
    DeferredApp, DeferredRegistration, DynamicStopError, DynamicSupervisorEntry,
    DynamicSupervisorError, DynamicSupervisorKey, DynamicSupervisorPolicy, DynamicSupervisorRef,
    EndpointRef, ExternalActor, ExternalActorError, ExternalTarget, ForwardCalls, HasActor,
    HasDynamicSupervisor, HasKeyedPool, HasVirtualActors, InitialTick, IntoMethodAnswer,
    KeyRetentionPolicy, KeyedPoolRef, KeyedPoolRegistration, KeyedPooled, LaunchError,
    LocalCallError, LocalClient, LocalTrySendError, MailboxCapacity, MailboxCapacityError,
    MessageOf, MethodActor, MethodCalls, MethodEvent, OverloadPolicy, PeriodicActor, PipeRefusal,
    Pooled, PreparedApp, ProtocolOf, RegisteredActor, Registration, Registrations, ReplyHandle,
    RunningApp, ShutdownError, ShutdownSignal, StartedChild, StartupBuilder, StartupContext,
    StartupError, StopHandle, Supervised, TickAction, TryTellCalls, VirtualActorFactory,
    VirtualActorPolicy, VirtualActorRecovery, VirtualActors, VirtualActorsKey,
    VirtualActorsRegistration, VirtualActorsSpec,
};
pub use crate::application::{
    ActorNodeKind, ActorNodeSnapshot, ActorNodeStatus, ApplicationStopState, Declared,
    EmptySupervisorGroup, EntityFamilyKind, EntityFamilySnapshot, FirstMember, FromFactory,
    FromGroup, GroupContext, GroupMember, GroupMemberSnapshot, GroupRoster, HasPeer, InGroup,
    MailboxSnapshot, MorePeers, NextMember, NoMembers, OnePeer, SupervisionStrategy,
    SupervisionTreeSnapshot, SupervisorGroup, SupervisorGroupRegistration,
};
#[cfg(feature = "durable")]
pub use crate::application::{AggregateRegistration, HasAggregate, HostedAggregate};
pub use crate::application::{
    BatchCalls, BatchPooled, BatchedCall, CallLanes, FairPooled, FlowCalls, FlowOf, LedgerOverflow,
    RateLimited, ShutdownBudget, ShutdownBudgetError, StashingActor, UnstashedCalls,
};
pub use crate::application::{
    HasPubSub, HostedPubSub, PubSubError, PubSubHosting, PubSubRef, PubSubSubscription, Published,
};
#[cfg(feature = "axum")]
pub use crate::application::{LocalHttp, NoExposedActors, ServeError};
pub use crate::application::{blocking, calls, time};
pub use crate::interface::{ApplicationHandle, ApplicationLifecycle};
pub use crate::ports::identity::CallContext;
pub use bombay_engine::{Completion, SettlementFailure};
pub use bombay_macros::{actor, main, test};
pub use communication::{TrySendError, UserPriority};
mod actor_execution;
mod actor_outcome;
mod address;
mod application;
mod capabilities;
pub(crate) mod domain;
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
pub mod durable;
pub mod entity;
#[cfg(feature = "axum")]
pub mod http;
mod interface;
mod launch;
mod local;
/// The local receipt mint and authorization check over the contracts in
/// [`ports::identity`].
pub mod identity {
    pub use crate::local::identity::Identity;
}
/// In-memory placement authority, live grants and restore checks for the contracts in
/// [`ports::placement`].
pub mod placement {
    pub use crate::local::active_grant::{
        ActiveGrantConfig, ActiveGrantError, ActiveGrantTable, AdvertisementGrantCheck,
        ClaimStanding, GrantRenewalError, ReconcileOutcome, ReservedScopeSlot, RetirementPace,
        SlotPromotionError,
    };
    pub use crate::local::placement_memory::{
        AuthorityClockError, DurableAssignmentConfig, InMemoryPlacementAuthority,
        InMemoryPlacementConfig,
    };
    pub use crate::local::placement_mode::PlacementAuthorityMode;
    pub use crate::local::restore_gate::verify_restore;
    pub use crate::local::static_membership::StaticMembership;
    pub use crate::local::storm_limiter::{SharedStormLimiter, StormReservation};
}
pub use capabilities::interpreters::{
    ExternalRequest, Interpreted, InterpreterFactory, NativeHost, Runtime,
};
#[allow(
    dead_code,
    reason = "Bombay uses pair publication while this same private source retains the separately verified keyed Observe API"
)]
mod observe;
pub mod ports;
#[cfg(feature = "remote")]
#[path = "remote/mod.rs"]
mod remote_adapter;
/// The automatic mTLS mesh, with `remote`.
///
/// `App::new().identity(identity)` joins an application to its deployment's
/// mesh: `.actor(actor.expose())` makes a `#[bombay::actor(remote)]` actor
/// callable by this node's AID, and `app.remote::<A>(peer)` calls actors on
/// peer nodes. The identity provider owns keys and proofs; every call ends
/// in a value, a proven refusal or denial, or explicit uncertainty.
#[cfg(feature = "remote")]
pub mod remote {
    pub use crate::application::{
        ConfiguredIdentity, DispatchError, Exposed, ExposedKeyed, ExposedRegistration,
        ExposedVirtualActors, FanOutCallOptions, HasTopicPublisher, IgnoredNotices,
        KeyedActorTarget, KeyedRemoteActor, Meshed, RemoteActor, RemoteCallOptions,
        RemoteFanOutActor, RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef,
        TopicAction, TopicActor, TopicActorRegistration, TopicNotice, TopicPublisherApp,
        TopicPublisherKey, TopicPublisherRegistration,
    };
    #[cfg(feature = "durable")]
    pub use crate::application::{TopicEvent, TopicProducer};
    pub use crate::local::topic_checkpoints::{
        InMemoryTopicCheckpoints, InMemoryTopicCheckpointsConfig,
    };
    pub use crate::ports::identity::{
        DelegationChain, DelegationDepth, DelegationGrant, DelegationLimits, DelegationRoot,
        GrantAuthority, GrantId, GrantParent, GrantRefusal,
    };
    pub use crate::remote_adapter::{
        AcceptedMilestone, AcceptedReplyFrame, AdvertisedProtocol, AdvertisementEndpoint,
        AdvertisementError, AdvertisementLimits, AdvertisementRoute, AdvertisementVersion,
        AdvertisementWithdrawal, AuthorityFloor, AuthorityRevision, AuthorizationDenial,
        AuthorizationRefusal, BinaryWireError, CallContext, CallOutput, CollectedCommand,
        CollectedFanOut, CollectedQuery, CollectedRead, CollectionCompleteness, CollectorDecision,
        CommandExpectedEpoch, CommittedFraming, CommittedReplyFrame, CompatibilityRefusal,
        CompatibilityRequirement, ConnectEndpoints, ConnectStrategy, ConnectionEndpoints,
        ControllerAuthorityFallback, CredentialSource, DEFAULT_CALL_TIMEOUT,
        DEFAULT_DISCOVERY_TIMEOUT, DEFAULT_DISCOVERY_TTL_MILLIS, DEFAULT_MESH_WIRE_LIMITS,
        DecodedReplyFrame, DeploymentId, DirectRoute, DiscoveryEpoch, DiscoveryPublishPhase,
        DuplicateResponderPolicy, EndpointSelectionReport, EnvelopeError, EvictionReport,
        ExpectedEpoch, FanOutCaller, FanOutCollector, FanOutDecision, FanOutOptionsError,
        FanOutReadOptions, FanOutReadOutcome, FanOutTargetPolicy, ForwardingConfig,
        ForwardingConfigError, ForwardingHop, ForwardingLimits, ForwardingProvenance,
        ForwardingRefusal, ForwardingSupport, HIGH_ASSURANCE_MESH_WIRE_LIMITS, HostingGrant,
        IdentityStartupError, InboundCall, InboundJobDelivery, IssuerAuthority,
        JOB_WIRE_SCHEMA_VERSION, JobDeliveryOutcome, JobExposure, JobPeerResolver, JobResponder,
        JobRouteError, JobTransportConfigError, LinkKeepAlive, LinkKeepAliveError,
        MAX_TOPIC_NAME_BYTES, MAX_TOPIC_REPLAY_CAPACITY, MeshCloseError, MeshControl,
        MeshControlError, MeshIdentity, MeshStartupError, MeshWireLimits, MilestoneMode, Network,
        NetworkLayout, NetworkLayoutKind, NoCheckpoint, NodeAdvertisement, NodeAid,
        OperationMutability, OperationPermission, OverloadedReplyFrame, OwnedResponderAuthority,
        OwnershipEpoch, PeerFanOutOutcome, PeerReadFailure, PlacedMeshConfig, PlacedMeshControl,
        PlacedMeshControlError, PlacedMeshIdentity, PlacedProtocolBinding, PlacedSessionEnd,
        PlacementViewConfig, PublishTopicEffect, PublisherKey, QueryCodecError,
        QueryCollectionError, QueryFinishError, QueryKind, QueryLimits, QueryRefusal,
        QueryTargetPolicy, QueryWireDirective, QueryWireKind, ReadConsolidation, RemoteCallError,
        RemoteCaller, RemoteRefusal, RemoteUncertainty, ReplyCollector, ReplyConsolidationPolicy,
        ReplyMilestoneKind, ReplyObservation, ResolvedJobPeer, ResponderDenial,
        ResponderGrantAuthority, ResponderGrantRefusal, ResponderIdentity, ResponderKey,
        ResponderReply, RevocationFloorState, RouteCache, RouteCacheConfig, RouteResolution,
        RouteTime, RouteUpdate, StartupPlacementMode, StreamTermination, SubscribeTopicEffect,
        SubscriberOverflowNotice, SubscriberOverflowPolicy, TopicAuthorityRequest,
        TopicCapabilityService, TopicCheckpoint, TopicCheckpointAdvance,
        TopicCheckpointCommitError, TopicCheckpointError, TopicCheckpointExpectation,
        TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointRevisionState,
        TopicCheckpointScope, TopicConfigError, TopicContract, TopicDelivery, TopicEffectDelivery,
        TopicEffectEvent, TopicHealingLimits, TopicMatchError, TopicName, TopicOperation,
        TopicProvenanceConfig, TopicProvenanceTracker, TopicPublicationBinding, TopicPublishError,
        TopicPublishReceipt, TopicPublishRefusal, TopicPublishUncertainty, TopicPublisher,
        TopicPublisherConfig, TopicPublisherId, TopicPublisherMeta, TopicPullSource, TopicRecv,
        TopicReplayCapacity, TopicReplayCapacityError, TopicReplayCompleteness, TopicReplayError,
        TopicReplayedFrame, TopicSequenceProvenance, TopicSubscribeError, TopicSubscribeRefusal,
        TopicSubscribeUncertainty, TopicSubscriber, TopicSubscriberConfig,
        TopicSubscriberEvictionReport, TopicSubscriberGate, TopicSubscriberMatch,
        TopicSubscriptionAdmission, TopicSubscriptionEnd, TopicSubscriptionId,
        TopicSubscriptionReceipt, TopicUnsubscribeReceipt, TopicUnsubscribeRefusal,
        TopicUnsubscribeUncertainty, TransportStartupError, UnreleasedClaim,
        UnsubscribeTopicEffect, VerifiedReplyFrame, WireEncoding, WireExpectedEpoch, WireProfile,
        WireQueryDirective, WireResponderGrant, WithdrawalUpdate, ZenohJobError, ZenohJobTransport,
        decode_query_directive, decode_reply_frame, decode_responder_grant, discovery,
        encode_query_directive, encode_responder_grant, job_key, job_protocol_name, json, key,
        query, request_binding, topic_wire, verify_denial_responder_grant, verify_responder_grant,
    };
}
mod retirement;
pub(crate) mod sim;
mod terminal;
mod termination;
pub mod testing;
mod topology;
mod worker_preparation;

pub(crate) use crate::actor_execution::ActorExecution;
pub(crate) use crate::actor_outcome::ActorExecutionOutcome;
pub use crate::launch::{ActorSpace, LaunchPhase};
pub use crate::local::endpoint::{ActorRef as ActorEndpoint, InstalledActor, SendError};
pub use crate::local::environment::LocalActivationRejection;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub use crate::local::process_port::{FramedProcessPort, FramedProcessPortFactory};
pub use crate::local::reply::{ApplicationCallRefusal, CallError, Reply, ReplyToCaller};
pub use crate::local::stream_port::{
    ChannelStreamSource, StreamSubscription, StreamSubscriptionFactory,
};
pub(crate) use crate::retirement::Retirement;
pub use crate::terminal::{
    AbandonedEntry, ActorNotificationReceipts, RetiredActor, RetiredFamily,
    RetirementNotificationError, RetirementPhase, ShutdownReport,
};
#[cfg(feature = "durable")]
pub use crate::terminal::{FollowerEndKind, RetiredFollower};
pub use crate::termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
pub use crate::topology::Hosts;
pub use crate::worker_preparation::{
    WorkerFactory, WorkerPreparationSource, WorkerPreparationStart,
};
pub use bytes::Bytes;

/// Conventional imports for Bombay applications.
pub mod prelude {
    pub use crate::actors::ActorExt;
    pub use crate::behavior::{
        Actions, BehaviorActed, ChildDelivery, ChildRole, Children, CreationRejection, Delivery,
        EstablishedCreation, EstablishedDelivery, EstablishedRecipient, Never, Protocol, Recipient,
        Step,
    };
    #[cfg(feature = "durable")]
    pub use crate::durable::{
        CommitTablesError, CommittedBatch, Decision, DeclaredProjectionTables, DurableState,
        DurableStateError, DurableStateHosting, DurableStoreBackend, Entities, EntityRef,
        ExpectedEntry, ExpiredCursor, ExpiredPage, ExpiryTick, FedBy, HasDeclaredTable, Hosted,
        IdentityCorrelator, IntakeStart, JobChange, JobDraft, JobQueue, JobQueueError,
        JobQueueHosting, JobSource, JobStatus, KeyCondition, MnesisStreamSource, Namespace,
        ProjectedEvent, ProjectionHosting, ProjectionOwner, ProjectionProgress, ProjectionRef,
        ProjectionSchemaPolicy, ProjectionSink, ProjectionSinkHosting, ProjectionStatus,
        ProjectionStreamFilter, ProjectionTables, ProjectionView, ReadOnly, ReadOnlyEntities,
        ReadOnlyEntityRef, ReadOnlyStateTable, ReadWrite, SagaCorrelator, SagaCursorStatus,
        SagaCursorView, SagaHosting, SagaReactionArm, SagaRef, SagaRefusalSummary, SagaRouter,
        ScanLimit, SinkCatchUpError, SinkRef, StateCommand, StateEffect, StateEntities,
        StateEntityRef, StateTable, StateTableError, StateTableHosting, StateTableReadError,
        StateTableSchema, StoreConfig, StoreFaultEscalation, TableBatch, TableBatchBuilder,
        TableChanges, TableChangeset, TableEntry, TableKey, TableMutation, TablePage,
        TableProjectionHosting, TableProjectionOwner, TableProjector, TableRange, TableRejection,
        VersionedState,
    };
    #[cfg(feature = "durable")]
    pub use crate::ports::job::{
        JobAttempt, JobDelivery, JobOutcome, JobQueueName, JobQueueSchema, JobSchedule, JobTiming,
        JobTimings, JobWorker, PersistentTimestamp, UniqueKey,
    };
    #[cfg(feature = "remote")]
    pub use crate::remote::{
        AuthorityFloor, AuthorityRevision, ConnectEndpoints, EndpointSelectionReport,
        EvictionReport, FanOutCallOptions, HIGH_ASSURANCE_MESH_WIRE_LIMITS, HasTopicPublisher,
        MeshControl, MeshControlError, MeshIdentity, MeshWireLimits, RemoteActor, RemoteCallError,
        RemoteCallOptions, RemoteFanOutProtocol, RemoteProtocol, RemoteRef, RevocationFloorState,
        TopicReplayCapacity, TopicReplayCompleteness, TopicSubscriberEvictionReport, WireEncoding,
    };
    pub use crate::{
        ActorAnswer, ActorEndpoint, ActorInterface, ActorRef, Answer, App, AppLifecycle,
        ApplicationCallRefusal, ApplicationClient, ApplicationSender, Bytes, CallContext,
        CallError, CallReply, CastCalls, ChannelStreamSource, ClientTargetError, Completion,
        DynamicSupervisorPolicy, DynamicSupervisorRef, EndpointRef, ExternalActor,
        ExternalActorError, ExternalTarget, ForwardCalls, HasActor, HasDynamicSupervisor,
        HasKeyedPool, InitialTick, IntoMethodAnswer, KeyRetentionPolicy, KeyedPoolRef,
        LocalCallError, LocalTrySendError, MailAddr, MethodCalls, PeriodicActor, PipeRefusal,
        PreparedApp, RegisteredActor, Registrations, Reply, ReplyHandle, ReplyToCaller, RunningApp,
        SettlementFailure, ShutdownError, ShutdownReport, ShutdownSignal, Snapshot, SnapshotReader,
        SnapshotWriter, StartedChild, StartupContext, StartupError, StopHandle, StreamSubscription,
        StreamSubscriptionFactory, Supervised, TryTellCalls, VirtualActorPolicy,
        VirtualActorRecovery, VirtualActors, VirtualActorsSpec,
    };
    pub use crate::{
        ActorNodeKind, ActorNodeSnapshot, ActorNodeStatus, ApplicationStopState,
        EmptySupervisorGroup, EntityFamilyKind, EntityFamilySnapshot, GroupContext,
        GroupMemberSnapshot, MailboxSnapshot, SupervisionStrategy, SupervisionTreeSnapshot,
        SupervisorGroup,
    };
    pub use crate::{
        BatchLimits, BatchedCall, FlowCalls, HasPubSub, PubSubHosting, PubSubRef,
        PubSubSubscription, RatePolicy, UserPriority, calls,
    };
    #[cfg(not(any(target_os = "ios", target_os = "android")))]
    pub use crate::{FramedProcessPort, FramedProcessPortFactory};
    #[cfg(feature = "durable")]
    pub use crate::{
        HasDurableState, HasJobQueue, HasProjectedTable, HasProjection, HasProjectionSink, HasSaga,
        HasStateTable, HasTableProjection,
    };
    pub use behavior_actors::{
        Activate, Crash, Exit, Machine, MachineError, Move, ShutdownRejection, StopOnShutdown,
        TimerId,
    };
}

#[cfg(test)]
use crate::testing::{LedgerProtocol, ShutdownLedger};

pub use crate::capabilities::{EstablishNativeChild, NativeChild, PendingChild};
