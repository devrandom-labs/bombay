//! Typed durable writer resolutions, authority errors, and cache states (`B5`).

use core::fmt;
use std::sync::Arc;

use mnesis::{AggregateRoot, Version};
use mnesis_store::inbox::{PolicyRevision, RecordedCommand};
use mnesis_store::{AllPosition, AppendError, StreamKey};

use crate::domain::durable::StreamVersion;
use crate::domain::placement::PeerHealth;
use crate::ports::identity::{DeploymentId, ProtocolName};

use super::command::record::{self, MalformedRecord, UnreadableRecord};
use super::command::{PrepareError, ReceiptMismatch};
use super::error_cause::{RecordedPosition, SharedError};
use super::job::JobRefusal;
use super::ledger::InboxFailure;
use super::migration::stream_head;
use super::namespace::ScopeError;
use super::placement::{
    AdmissionRefusal, Assignment, FenceRefusal, Holder, PlacementClaim, PlacementScope,
};
use super::replay::{IncompatibleEvent, Quarantine};
use super::sharding::ShardRefusal;
use super::{
    Accepted, AdvanceError, DeduplicationStop, Hosted, HostingEpoch, InboxViolation, PolicyError,
    RecordedEvidence, TransferError, VersionedState,
};

/// Exact stored outcome evidence, preserved before decoding application results.
pub enum Evidence<Position> {
    Matching(record::MatchingRecord<Position>),
    Unreadable(UnreadableRecord<Position, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

impl<Position: AllPosition> Evidence<Position> {
    /// The same evidence with its store position kept for diagnosis only.
    fn diagnostic(self) -> Evidence<RecordedPosition> {
        match self {
            Self::Matching(record) => Evidence::Matching(record.diagnostic()),
            Self::Unreadable(record) => Evidence::Unreadable(record.diagnostic()),
            Self::Head { head, record } => Evidence::Head {
                head,
                record: record::diagnostic(record),
            },
        }
    }
}

fn diagnostic_evidence<Position: AllPosition>(
    evidence: RecordedEvidence<Evidence<Position>>,
) -> RecordedEvidence<Box<Evidence<RecordedPosition>>> {
    match evidence {
        RecordedEvidence::Matching(record) => {
            RecordedEvidence::Matching(Box::new(record.diagnostic()))
        }
        RecordedEvidence::ConflictingPayload => RecordedEvidence::ConflictingPayload,
        RecordedEvidence::Unreadable(record) => {
            RecordedEvidence::Unreadable(Box::new(record.diagnostic()))
        }
    }
}

/// A matching command record that could not be read back.
pub enum RecordError {
    Format(UnreadableRecord<RecordedPosition, MalformedRecord>),
    Result(UnreadableRecord<RecordedPosition, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<RecordedPosition>,
    },
}

/// Whether the command ran, recovered an original result, or stopped with typed evidence.
#[derive(thiserror::Error)]
#[error("the call ended with `{}`", self.reason())]
pub enum Resolution<A: Hosted> {
    /// The guarded inbox committed the command.
    Committed {
        /// Whether the command appended events, and the state it left behind.
        accepted: Accepted<A::State>,
        /// The stream version of the native receipt.
        version: Option<Version>,
        /// Whether the native receipt matches the prepared write.
        receipt_check: Result<(), ReceiptMismatch>,
    },
    /// The aggregate refused the command; nothing was written.
    Rejected(A::Error),
    /// The current state and the version it was read at, in one turn without writing.
    Current(VersionedState<A::State>),
    /// The current stream version, or `None` for a pristine stream, read without writing.
    Version(Option<Version>),
    /// The `HostingEpoch` currently held by this activation's active writer, or `None` if cold.
    HostingEpoch(Option<HostingEpoch>),
    /// This activation acquired or verified its active writer claim at this `HostingEpoch`.
    Activated(HostingEpoch),
    /// A job this Entity set for itself was not applied; nothing was written.
    JobRefused(#[source] JobRefusal),
    /// The store proves the call did nothing, for a passing cause. The same call may be repeated.
    NotApplied(SharedError),
    /// The command was committed earlier; its recorded decision.
    Recovered {
        /// Whether the original command appended events.
        accepted: Accepted<()>,
        /// The stream version its receipt recorded.
        version: Option<Version>,
    },
    /// The point read saw no record. An overlapping write or an omitted result
    /// can still have committed.
    Missing,
    /// Opening the initial command policy on a pristine recipient stream failed.
    Advance(AdvanceError),
    /// The command window or an earlier record stopped the command. The recorded evidence is
    /// boxed so that this cold stop does not widen every other resolution.
    Retention(DeduplicationStop<Box<Evidence<RecordedPosition>>>),
    Unreadable(RecordError),
    Read(SharedError),
    Policy {
        cause: PolicyError,
        observed: Option<RecordedEvidence<Box<Evidence<RecordedPosition>>>>,
    },
    PolicyChanged {
        expected: PolicyRevision,
        current: PolicyRevision,
    },
    Inbox(InboxViolation),
    Authority(AuthorityError),
    /// The attempt made no changes. An absent `actual` gives no head proof.
    Conflict {
        expected: Option<Version>,
        actual: Option<Version>,
    },
    Regressed {
        floor: Option<Version>,
        actual: Option<Version>,
    },
    ReplayRead {
        stream: StreamKey,
        cause: SharedError,
    },
    Quarantined(Arc<Quarantine<IncompatibleEvent<SharedError>>>),
    Prepare(PrepareError),
    /// A submission error whose precise store cause is still owned by the caller.
    Uncertain(AppendError<SharedError>),
    /// The store family was fail-closed poisoned by an earlier fatal durability fault (`B5`).
    StorePoisoned,
}

impl<A: Hosted> From<InboxFailure> for Resolution<A> {
    fn from(failure: InboxFailure) -> Self {
        match failure {
            InboxFailure::NotApplied(cause) => Self::NotApplied(cause),
            InboxFailure::Store(cause) => Self::Read(cause),
        }
    }
}

impl<A: Hosted> Resolution<A> {
    /// The name of this resolution without its evidence.
    pub(in crate::durable) const fn reason(&self) -> &'static str {
        match self {
            Self::Committed { .. } => "Committed",
            Self::Rejected(_) => "Rejected",
            Self::Current(_) => "Current",
            Self::Version(_) => "Version",
            Self::HostingEpoch(_) => "HostingEpoch",
            Self::Activated(_) => "Activated",
            Self::JobRefused(JobRefusal::IntakeBehind) => "JobRefused(IntakeBehind)",
            Self::JobRefused(JobRefusal::Superseded) => "JobRefused(Superseded)",
            Self::NotApplied(_) => "NotApplied",
            Self::Recovered { .. } => "Recovered",
            Self::Missing => "Missing",
            Self::Advance(_) => "Advance",
            Self::Retention(_) => "Retention",
            Self::Unreadable(_) => "Unreadable",
            Self::Read(_) => "Read",
            Self::Policy { .. } => "Policy",
            Self::PolicyChanged { .. } => "PolicyChanged",
            Self::Inbox(_) => "Inbox",
            Self::Authority(_) => "Authority",
            Self::Conflict { .. } => "Conflict",
            Self::Regressed { .. } => "Regressed",
            Self::ReplayRead { .. } => "ReplayRead",
            Self::Quarantined(_) => "Quarantined",
            Self::Prepare(_) => "Prepare",
            Self::Uncertain(_) => "Uncertain",
            Self::StorePoisoned => "StorePoisoned",
        }
    }
}

/// Names the resolution only: an aggregate's state and error need not be `Debug`.
impl<A: Hosted> fmt::Debug for Resolution<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.reason())
    }
}

impl<A: Hosted> From<AdvanceError> for Resolution<A> {
    fn from(error: AdvanceError) -> Self {
        match error {
            AdvanceError::NotApplied(cause) => Self::NotApplied(cause),
            refused => Self::Advance(refused),
        }
    }
}

impl<A: Hosted> Resolution<A> {
    /// A retention stop whose recorded evidence keeps its store position for diagnosis only.
    pub(super) fn retained<Position: AllPosition>(
        stop: DeduplicationStop<Evidence<Position>>,
    ) -> Self {
        Self::Retention(match stop {
            DeduplicationStop::DuplicateRecorded(record) => {
                DeduplicationStop::DuplicateRecorded(Box::new(record.diagnostic()))
            }
            DeduplicationStop::ConflictingPayload => DeduplicationStop::ConflictingPayload,
            DeduplicationStop::Unreadable(record) => {
                DeduplicationStop::Unreadable(Box::new(record.diagnostic()))
            }
            DeduplicationStop::RetentionExpired { through, recorded } => {
                DeduplicationStop::RetentionExpired {
                    through,
                    recorded: recorded.map(diagnostic_evidence),
                }
            }
            DeduplicationStop::InconsistentHorizon {
                issued_through,
                observed,
                recorded,
            } => DeduplicationStop::InconsistentHorizon {
                issued_through,
                observed,
                recorded: diagnostic_evidence(recorded),
            },
            DeduplicationStop::Refused(refusal) => DeduplicationStop::Refused(refusal),
        })
    }

    /// An unusable command policy and the record observed beside it.
    pub(super) fn policy<Position: AllPosition>(
        cause: PolicyError,
        observed: Option<RecordedEvidence<Evidence<Position>>>,
    ) -> Self {
        Self::Policy {
            cause,
            observed: observed.map(diagnostic_evidence),
        }
    }

    /// Whether this resolution witnesses a fatal underlying store I/O or corruption fault
    /// requiring node escalation under [`StoreFaultEscalation::FailClosedShutdown`](super::StoreFaultEscalation::FailClosedShutdown) (`B5`).
    ///
    /// Normal domain rejections (`Rejected`) and optimistic concurrency conflicts (`Conflict`,
    /// `AppendError::Conflict`) NEVER trigger escalation.
    pub(crate) const fn is_fatal_store_fault(&self) -> bool {
        match self {
            Self::Committed {
                receipt_check: Err(_),
                ..
            }
            | Self::Read(_)
            | Self::ReplayRead { .. }
            | Self::Quarantined(_)
            | Self::Unreadable(_)
            | Self::Inbox(_)
            | Self::Regressed { .. }
            | Self::StorePoisoned => true,
            Self::Uncertain(append_error) => matches!(append_error, AppendError::Store(_)),
            Self::Advance(advance_error) => advance_error.is_fatal_store_fault(),
            Self::Committed {
                receipt_check: Ok(()),
                ..
            }
            | Self::Rejected(_)
            | Self::Current(_)
            | Self::Version(_)
            | Self::HostingEpoch(_)
            | Self::Activated(_)
            | Self::JobRefused(_)
            | Self::NotApplied(_)
            | Self::Recovered { .. }
            | Self::Missing
            | Self::Retention(_)
            | Self::Policy { .. }
            | Self::PolicyChanged { .. }
            | Self::Authority(_)
            | Self::Conflict { .. }
            | Self::Prepare(_) => false,
        }
    }
}

/// Failure to acquire or retain the precise writer claim.
#[derive(Debug)]
pub enum AuthorityError {
    Scope(ScopeError<SharedError>),
    PlacementMap(SharedError),
    MissingHostIdentity,
    WrongDeployment {
        expected: DeploymentId,
        observed: DeploymentId,
    },
    Reserve(SharedError),
    WrongScope {
        expected: PlacementScope,
        reservation: Box<Assignment>,
    },
    WrongTarget {
        expected: Holder,
        reservation: Box<Assignment>,
    },
    WrongFamily {
        expected: ProtocolName,
        reservation: Box<Assignment>,
    },
    WrongPrior {
        observed: Option<HostingEpoch>,
        reservation: Box<Assignment>,
    },
    Transfer {
        prior: Option<HostingEpoch>,
        reservation: Option<Box<Assignment>>,
        cause: TransferError,
    },
    Confirm {
        epoch: HostingEpoch,
        reservation: Box<Assignment>,
        cause: SharedError,
    },
    WrongClaim {
        reservation: Box<Assignment>,
        observed: Box<PlacementClaim>,
    },
    Observe(SharedError),
    Blocked {
        reason: AdmissionRefusal,
        authority: Result<(), FenceRefusal>,
    },
    Stale {
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    },
    EpochRegressed {
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    },
    /// This node does not hold the Entity's shard. The command did not run here.
    Shard(ShardRefusal),
}

pub(super) enum Claim {
    Local(HostingEpoch),
    Assigned(Box<AssignedClaim>),
}

pub(super) struct AssignedClaim {
    pub(super) exact: Arc<PlacementClaim>,
    pub(super) continuity: Option<PeerHealth>,
    /// The recorded final version of a planned handoff this claim adopted (`FAIL-07`).
    pub(super) recovery: Option<StreamVersion>,
}

impl Claim {
    pub(super) fn epoch(&self) -> HostingEpoch {
        match self {
            Self::Local(epoch) => *epoch,
            Self::Assigned(claim) => claim.exact.epoch,
        }
    }

    pub(super) const fn recovery(&self) -> Option<StreamVersion> {
        match self {
            Self::Local(_) => None,
            Self::Assigned(claim) => claim.recovery,
        }
    }
}

pub(super) enum Cache<A: Hosted> {
    Reload,
    Ready(AggregateRoot<A>),
    Quarantined(Arc<Quarantine<IncompatibleEvent<SharedError>>>),
}

pub(super) struct Writer<A: Hosted> {
    pub(super) claim: Claim,
    pub(super) floor: Option<Version>,
    pub(super) revision: PolicyRevision,
    pub(super) cache: Cache<A>,
}

impl<A: Hosted> Writer<A> {
    /// A fresh writer whose floor is the observed head, raised to a planned handoff's
    /// recorded version, so a store head below it is refused as `Regressed` (`FAIL-07`).
    pub(super) fn new(claim: Claim, head: Option<Version>, revision: PolicyRevision) -> Self {
        let floor = head.max(claim.recovery().and_then(stream_head));
        Self {
            claim,
            floor,
            revision,
            cache: Cache::Reload,
        }
    }

    /// The root that the last load left behind.
    pub(super) fn verified_root(&self) -> Result<&AggregateRoot<A>, Resolution<A>> {
        match &self.cache {
            Cache::Ready(root) => Ok(root),
            Cache::Reload => Err(Resolution::Prepare(PrepareError::Unloaded)),
            Cache::Quarantined(record) => Err(Resolution::Quarantined(Arc::clone(record))),
        }
    }

    pub(super) fn discard_behind_floor(&mut self) {
        if matches!(&self.cache, Cache::Ready(root) if root.version() < self.floor) {
            self.cache = Cache::Reload;
        }
    }
}
