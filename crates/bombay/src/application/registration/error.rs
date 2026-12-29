//! Why an application did not start: one registration's refusal, and the error the
//! application returns once everything started before it has retired.

use core::num::NonZeroUsize;

use behavior::AllocationRejection;
#[cfg(feature = "durable")]
use mnesis_store::table::ScanLimitError;
use tokio::runtime::TryCurrentError;

use super::super::Retired;
#[cfg(feature = "durable")]
use super::super::job_queue::JobQueueRefusal;
#[cfg(feature = "durable")]
use super::super::projection::ProjectionRefusal;
#[cfg(feature = "durable")]
use super::super::saga::SagaRefusal;
#[cfg(feature = "durable")]
use super::super::state_table::StateTableRefusal;
#[cfg(feature = "durable")]
use crate::durable::{ShardMetaError, SharedError};
use crate::entity::EntityCapacityError;
use crate::launch::LaunchPhase;
use crate::local::mailbox::MailboxCapacityError;
#[cfg(feature = "durable")]
use crate::ports::identity::ProtocolName;
#[cfg(feature = "remote")]
use crate::ports::topic::TopicName;
#[cfg(feature = "remote")]
use crate::remote_adapter::MeshStartupError;
use crate::terminal::ShutdownReport;
use crate::termination::ActorRetirementReport;

/// One registration's refusal before earlier registrations are retired.
pub(crate) enum StartupRefusal {
    Duplicate {
        actor: &'static str,
    },
    #[cfg(feature = "durable")]
    SharedStreamSpace {
        first: &'static str,
        second: &'static str,
    },
    #[cfg(feature = "durable")]
    Projection(ProjectionRefusal),
    #[cfg(feature = "durable")]
    Saga(SagaRefusal),
    #[cfg(feature = "durable")]
    StateTable(StateTableRefusal),
    #[cfg(feature = "durable")]
    JobQueue {
        queue: &'static str,
        refusal: JobQueueRefusal,
    },
    #[cfg(feature = "remote")]
    DuplicateProtocol {
        protocol: &'static str,
        first: &'static str,
        second: &'static str,
    },
    Allocation {
        actor: &'static str,
        rejection: AllocationRejection,
    },
    Actor {
        actor: &'static str,
        phase: LaunchPhase,
        retirement: ActorRetirementReport,
    },
    NoWorkers {
        actor: &'static str,
    },
    ZeroQueueDwell {
        actor: &'static str,
    },
    TooManyWorkers {
        actor: &'static str,
        workers: NonZeroUsize,
    },
    BatchPartitions {
        actor: &'static str,
        cause: MailboxCapacityError,
    },
    EntityCapacity {
        entity: &'static str,
        error: EntityCapacityError,
    },
    UncountableRestarts {
        actor: &'static str,
        max_restarts: NonZeroUsize,
    },
    Stopped {
        actor: &'static str,
    },
    /// An exposed actor cannot be served under its protocol name.
    #[cfg(feature = "remote")]
    Mesh(MeshStartupError),
    #[cfg(feature = "remote")]
    TopicPublisher {
        topic: TopicName,
        error: Box<dyn core::error::Error + Send + Sync>,
    },
    #[cfg(feature = "remote")]
    TopicSubscriber {
        topic: TopicName,
        error: Box<dyn core::error::Error + Send + Sync>,
    },
}

impl StartupRefusal {
    pub(crate) fn after_retiring(self, retired: Retired) -> StartupError {
        let started = retired.into_report();
        match self {
            Self::Duplicate { actor } => StartupError::DuplicateActor { actor, started },
            #[cfg(feature = "durable")]
            Self::SharedStreamSpace { first, second } => StartupError::SharedStreamSpace {
                first,
                second,
                started,
            },
            #[cfg(feature = "durable")]
            Self::Projection(refusal) => refusal.after_retiring(started),
            #[cfg(feature = "durable")]
            Self::Saga(refusal) => refusal.after_retiring(started),
            #[cfg(feature = "durable")]
            Self::StateTable(refusal) => refusal.after_retiring(started),
            #[cfg(feature = "durable")]
            Self::JobQueue { queue, refusal } => StartupError::JobQueue {
                queue,
                refusal,
                started,
            },
            #[cfg(feature = "remote")]
            Self::DuplicateProtocol {
                protocol,
                first,
                second,
            } => StartupError::DuplicateProtocol {
                protocol,
                first,
                second,
                started,
            },
            Self::Allocation { actor, rejection } => StartupError::Allocation {
                actor,
                rejection,
                started,
            },
            Self::Actor {
                actor,
                phase,
                retirement,
            } => StartupError::Actor {
                actor,
                phase,
                retirement,
                started,
            },
            Self::NoWorkers { actor } => StartupError::NoWorkers { actor, started },
            Self::ZeroQueueDwell { actor } => StartupError::ZeroQueueDwell { actor, started },
            Self::TooManyWorkers { actor, workers } => StartupError::TooManyWorkers {
                actor,
                workers,
                started,
            },
            Self::BatchPartitions { actor, cause } => StartupError::BatchPartitions {
                actor,
                cause,
                started,
            },
            Self::EntityCapacity { entity, error } => StartupError::EntityCapacity {
                entity,
                error,
                started,
            },
            Self::UncountableRestarts {
                actor,
                max_restarts,
            } => StartupError::UncountableRestarts {
                actor,
                max_restarts,
                started,
            },
            Self::Stopped { actor } => StartupError::Stopped { actor, started },
            #[cfg(feature = "remote")]
            Self::Mesh(error) => StartupError::Mesh { error, started },
            #[cfg(feature = "remote")]
            Self::TopicPublisher { topic, error } => StartupError::TopicPublisher {
                topic,
                error,
                started,
            },
            #[cfg(feature = "remote")]
            Self::TopicSubscriber { topic, error } => StartupError::TopicSubscriber {
                topic,
                error,
                started,
            },
        }
    }
}

/// Why an application did not start.
///
/// Every variant names the registration that failed and carries the joined
/// evidence of the registrations that had started before it. A join failure
/// found while retiring them stays on its actor's
/// [`RetiredActor::join_error`](crate::RetiredActor::join_error).
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// The application was opened outside a Tokio runtime; nothing was started.
    #[error("the application was opened outside a Tokio runtime")]
    NoRuntime(#[source] TryCurrentError),
    /// An earlier registration was refused, or its future was dropped, and everything
    /// that had started was retired.
    #[error("the application was already rolled back")]
    RolledBack,
    /// The same actor or aggregate type was registered twice.
    #[error("actor `{actor}` is registered more than once")]
    DuplicateActor {
        /// The registered actor's type name.
        actor: &'static str,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// Two aggregates registered on the same store share one stream key space.
    #[cfg(feature = "durable")]
    #[error(
        "aggregates `{first}` and `{second}` share one stream key space; isolate each with `.family(..)` or `.namespace(..)`"
    )]
    SharedStreamSpace {
        /// The earlier aggregate's type name.
        first: &'static str,
        /// The conflicting aggregate's type name.
        second: &'static str,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A projection could not load its checkpoint or fold the log's backlog.
    #[cfg(feature = "durable")]
    #[error("projection `{projection}` (checkpoint `{}`) did not catch up", name.as_str())]
    Projection {
        /// The projector's type name.
        projection: &'static str,
        /// The projection's checkpoint name.
        name: ProtocolName,
        /// The original projector, codec, store or checkpoint error.
        #[source]
        error: SharedError,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// Two projections have one checkpoint: the same name, owner and filter.
    #[cfg(feature = "durable")]
    #[error("projection `{projection}` reuses checkpoint `{}` of an earlier projection", name.as_str())]
    DuplicateProjection {
        /// The later projector's type name.
        projection: &'static str,
        /// The checkpoint name both use.
        name: ProtocolName,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// The store cannot answer a projection's stream filter.
    #[cfg(feature = "durable")]
    #[error("projection `{projection}` (checkpoint `{}`) cannot use its stream filter: {reason}", name.as_str())]
    ProjectionFilterUnsupported {
        /// The projector's type name.
        projection: &'static str,
        /// The projection's checkpoint name.
        name: ProtocolName,
        /// What the filter lacks.
        reason: &'static str,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// Two registrations claim the same durable state table key (either two
    /// `OpenApp::state_table` registrations or a state table also owned by a
    /// `TableProjector`).
    #[cfg(feature = "durable")]
    #[error(
        "state tables `{first}` and `{second}` claim the same durable table key; give each its own name or namespace"
    )]
    DuplicateStateTable {
        /// The earlier registration owning the table key.
        first: &'static str,
        /// The conflicting registration claiming the same table key.
        second: &'static str,
        /// Joined evidence of registrations started before this refusal.
        started: ShutdownReport,
    },
    /// A state table schema name or framed key was invalid.
    #[cfg(feature = "durable")]
    #[error("state table `{schema}` has an invalid durable table key: {error}")]
    InvalidStateTable {
        /// The state table schema's type name.
        schema: &'static str,
        /// Why the table name or framed key was rejected.
        #[source]
        error: SharedError,
        /// Joined evidence of registrations started before this refusal.
        started: ShutdownReport,
    },
    /// The store's batch limit is no usable page for the sweep of a durable state's
    /// expired rows.
    #[cfg(feature = "durable")]
    #[error("durable state `{state}` cannot sweep its expired rows")]
    DurableStateSweep {
        /// The state's type name.
        state: &'static str,
        /// The refused page size.
        #[source]
        error: ScanLimitError,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    #[cfg(feature = "durable")]
    #[error("durable state `{state}` cannot use its store: {error}")]
    ShardLayout {
        state: &'static str,
        #[source]
        error: ShardMetaError,
        started: ShutdownReport,
    },
    /// The store is an unsharded singleton, or another family configured the group
    /// differently.
    #[cfg(feature = "durable")]
    #[error("durable family `{state}` cannot join its shard group: {error}")]
    ShardGroup {
        state: &'static str,
        #[source]
        error: SharedError,
        started: ShutdownReport,
    },
    /// A job queue was refused, or did not turn the log's backlog into jobs.
    #[cfg(feature = "durable")]
    #[error("job queue `{queue}` did not start: {refusal}")]
    JobQueue {
        /// The queue's schema type name.
        queue: &'static str,
        /// Why it did not start.
        #[source]
        refusal: JobQueueRefusal,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A saga was registered without any reaction, so its cursor would react to nothing.
    #[cfg(feature = "durable")]
    #[error("saga `{saga}` (family `{}`) declares no reaction", family.as_str())]
    SagaWithoutReactions {
        /// The saga's type name.
        saga: &'static str,
        /// The saga's Entity family.
        family: ProtocolName,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// Two reactions of one saga read the same event type of one upstream family, or
    /// a reaction lists no event type at all.
    #[cfg(feature = "durable")]
    #[error(
        "saga `{saga}` (family `{}`) has no single reaction for the events of family `{}`",
        family.as_str(),
        source_family.as_str()
    )]
    DuplicateSagaReaction {
        /// The saga's type name.
        saga: &'static str,
        /// The saga's Entity family.
        family: ProtocolName,
        /// The upstream family the ambiguous or empty reaction reads.
        source_family: ProtocolName,
        /// As [`Self::SagaWithoutReactions::started`].
        started: ShutdownReport,
    },
    /// The store assigns writers through a placement authority, which a saga's
    /// single-owner cursor does not take part in.
    #[cfg(feature = "durable")]
    #[error(
        "saga `{saga}` (family `{}`) cannot be hosted on a store with assigned writer placement",
        family.as_str()
    )]
    SagaAssignedPlacementUnsupported {
        /// The saga's type name.
        saga: &'static str,
        /// The saga's Entity family.
        family: ProtocolName,
        /// As [`Self::SagaWithoutReactions::started`].
        started: ShutdownReport,
    },
    /// A saga could not claim its cursor, load its checkpoint or react to the log's
    /// backlog.
    #[cfg(feature = "durable")]
    #[error("saga `{saga}` (family `{}`) did not catch up", family.as_str())]
    Saga {
        /// The saga's type name.
        saga: &'static str,
        /// The saga's Entity family.
        family: ProtocolName,
        /// The original store, codec or saga-callback error.
        #[source]
        error: SharedError,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// Two exposed actors share one mesh protocol name.
    #[cfg(feature = "remote")]
    #[error(
        "actors `{first}` and `{second}` are both exposed as protocol `{protocol}`; give one its own `remote = \"name\"`"
    )]
    DuplicateProtocol {
        /// The shared protocol name.
        protocol: &'static str,
        /// The earlier exposed actor's type name.
        first: &'static str,
        /// The conflicting exposed actor's type name.
        second: &'static str,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// The application's local address space is exhausted.
    #[error("no local address could be allocated for actor `{actor}`")]
    Allocation {
        /// The registered actor's type name.
        actor: &'static str,
        /// The exact allocation rejection.
        #[source]
        rejection: AllocationRejection,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// One actor did not reach its running state.
    #[error("actor `{actor}` failed to start: {phase:?}")]
    Actor {
        /// The registered actor's type name.
        actor: &'static str,
        /// The startup phase that failed.
        phase: LaunchPhase,
        /// The runtime's joined assessment of the failed actor.
        retirement: ActorRetirementReport,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A pool was registered with zero workers.
    #[error("actor `{actor}` was registered as a pool of zero workers")]
    NoWorkers {
        /// The registered actor's type name.
        actor: &'static str,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A pool was registered with a queue dwell of zero, which would return
    /// every queued call.
    #[error("the pool of actor `{actor}` was registered with a queue dwell of zero")]
    ZeroQueueDwell {
        /// The registered actor's type name.
        actor: &'static str,
        /// As [`Self::NoWorkers::started`].
        started: ShutdownReport,
    },
    /// A keyed pool was registered with more workers than a key's hash can
    /// select among.
    #[error("the keyed pool of actor `{actor}` cannot select among {workers} workers")]
    TooManyWorkers {
        /// The registered actor's type name.
        actor: &'static str,
        /// The registered worker count.
        workers: NonZeroUsize,
        /// As [`Self::NoWorkers::started`].
        started: ShutdownReport,
    },
    /// A batching pool was registered with more partitions than its batcher's
    /// mailbox can have slots.
    #[error("the batching pool of actor `{actor}` cannot track that many partitions")]
    BatchPartitions {
        /// The registered actor's type name.
        actor: &'static str,
        /// The refused mailbox size.
        #[source]
        cause: MailboxCapacityError,
        /// As [`Self::NoWorkers::started`].
        started: ShutdownReport,
    },
    /// A virtual actor family was registered with a capacity it cannot hold.
    #[error("the family of virtual actor `{entity}` cannot hold its configured capacity")]
    EntityCapacity {
        /// The virtual actor's type name.
        entity: &'static str,
        /// Which limit was refused.
        #[source]
        error: EntityCapacityError,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A supervisor group's declared or group-scaled replacement limit exceeds
    /// what a supervisor counts ([`u32::MAX`]).
    #[error(
        "supervisor group `{actor}` restart limit ({max_restarts}) exceeds the replacements a supervisor counts"
    )]
    UncountableRestarts {
        /// The type name of the group's member list.
        actor: &'static str,
        /// The declared restart limit.
        max_restarts: NonZeroUsize,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A supervisor stopped before its actor became ready.
    #[error("the supervisor of actor `{actor}` stopped before the actor was ready")]
    Stopped {
        /// The registered actor's type name.
        actor: &'static str,
        /// Joined evidence of every started registration, this supervisor
        /// included.
        started: ShutdownReport,
    },
    /// The mesh did not open, or an exposed actor's route was not declared.
    #[cfg(feature = "remote")]
    #[error("the mesh did not start")]
    Mesh {
        /// The mesh's refusal.
        #[source]
        error: MeshStartupError,
        /// Joined evidence of every started registration; empty when the
        /// session did not open.
        started: ShutdownReport,
    },
    /// A declaratively registered [`TopicPublisher`](crate::remote::TopicPublisher)
    /// could not be opened during startup.
    #[cfg(feature = "remote")]
    #[error("topic publisher `{topic}` did not start")]
    TopicPublisher {
        /// The topic name that failed to open.
        topic: TopicName,
        /// The underlying topic publication refusal.
        #[source]
        error: Box<dyn core::error::Error + Send + Sync>,
        /// Joined evidence of every started registration before this failure.
        started: ShutdownReport,
    },
    /// The subscription of a [`TopicActor`](crate::remote::TopicActor) was
    /// refused during startup.
    #[cfg(feature = "remote")]
    #[error("topic subscriber `{topic}` did not start")]
    TopicSubscriber {
        /// The topic name whose subscription was refused.
        topic: TopicName,
        /// The underlying topic subscription refusal.
        #[source]
        error: Box<dyn core::error::Error + Send + Sync>,
        /// Joined evidence of every started registration before this failure.
        started: ShutdownReport,
    },
}
