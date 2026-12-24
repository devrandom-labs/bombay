//! Typed durable writer resolutions, authority errors, and cache states (`B5`).

use std::sync::Arc;

use mnesis::{Aggregate, AggregateRoot, Version};
use mnesis_store::inbox::{PolicyRevision, RecordedCommand};
use mnesis_store::{AppendError, RawEventStore, StreamKey};

use crate::domain::durable::StreamVersion;
use crate::domain::placement::PeerHealth;
use crate::ports::identity::{DeploymentId, ProtocolName};
use crate::ports::reminder::ReminderRefusal;

use super::command::record::{self, MalformedRecord, UnreadableRecord};
use super::command::{Failure, ReceiptMismatch};
use super::migration::stream_head;
use super::namespace::ScopeError;
use super::placement::{
    AdmissionRefusal, Assignment, FenceRefusal, Holder, PlacementClaim, PlacementScope,
};
use super::reminder::MnesisRemindersError;
use super::replay::{EventError, Quarantine};
use super::{
    AdvanceError, ConfirmedAnswer, DeduplicationStop, EventCodec, Hosted, HostingEpoch,
    InboxViolation, PolicyError, RecordedEvidence, TransferError, VersionedState,
};

type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;
type StoreErrorOf<Backend> = <Backend as RawEventStore>::Error;
type AnswerOf<Backend, A> = ConfirmedAnswer<<A as Aggregate>::State, PositionOf<Backend>>;

/// Exact stored outcome evidence, preserved before decoding application results.
pub enum Evidence<Position> {
    Matching(record::MatchingRecord<Position>),
    Unreadable(UnreadableRecord<Position, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

/// A matching command record that could not be read back.
pub enum RecordError<Position> {
    Interrupted(RecordedCommand<Position>),
    Format(UnreadableRecord<Position, MalformedRecord>),
    Result(UnreadableRecord<Position, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

/// Whether the command ran, recovered an original result, or stopped with typed evidence.
pub enum Resolution<Backend: RawEventStore, A: Hosted, Codec: EventCodec<A>, AuthorityCause> {
    /// The guarded inbox committed the command.
    Committed {
        answer: AnswerOf<Backend, A>,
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
    /// A claimed reminder arrived on a cold/passivated activation whose stream still holds this epoch.
    WriterNotActive {
        observed: HostingEpoch,
    },
    /// A reminder delivery or recovery failed Layer 2a authority, claim, or scope checks.
    ReminderRefused(ReminderRefusal),
    /// Reading or verifying reminder state failed in the native reminder store.
    ReminderStore(MnesisRemindersError<Backend::Error>),
    /// The command was committed earlier; its recorded decision.
    Recovered(ConfirmedAnswer<(), PositionOf<Backend>>),
    /// The point read saw no record. An overlapping write or an omitted result
    /// can still have committed.
    Missing,
    /// Opening the initial command policy on a pristine recipient stream failed.
    Advance(AdvanceError<Backend::Error>),
    Retention(DeduplicationStop<Evidence<Backend::AllPosition>>),
    Unreadable(RecordError<Backend::AllPosition>),
    Read(StoreErrorOf<Backend>),
    Policy {
        cause: PolicyError,
        observed: Option<Box<RecordedEvidence<Evidence<Backend::AllPosition>>>>,
    },
    PolicyChanged {
        expected: PolicyRevision,
        current: PolicyRevision,
    },
    Inbox(InboxViolation),
    Authority(AuthorityError<Backend::Error, AuthorityCause>),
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
        cause: Backend::Error,
    },
    Quarantined(Arc<Quarantine<EventError<A, Codec>>>),
    Prepare(Failure<Codec, A>),
    /// A submission error whose precise store cause is still owned by the caller.
    Uncertain(AppendError<Backend::Error>),
    /// The store family was fail-closed poisoned by an earlier fatal durability fault (`B5`).
    StorePoisoned,
}

impl<Backend: RawEventStore, A: Hosted, Codec: EventCodec<A>, AuthorityCause>
    Resolution<Backend, A, Codec, AuthorityCause>
{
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
            Self::Advance(advance_error) => matches!(
                advance_error,
                AdvanceError::Read(_) | AdvanceError::Uncertain(_) | AdvanceError::Policy(_)
            ),
            Self::ReminderStore(rem_error) => matches!(
                rem_error,
                MnesisRemindersError::Read(_)
                    | MnesisRemindersError::Malformed(_)
                    | MnesisRemindersError::HeadRegressed { .. }
            ),
            Self::Committed {
                receipt_check: Ok(()),
                ..
            }
            | Self::Rejected(_)
            | Self::Current(_)
            | Self::Version(_)
            | Self::HostingEpoch(_)
            | Self::Activated(_)
            | Self::WriterNotActive { .. }
            | Self::ReminderRefused(_)
            | Self::Recovered(_)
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
pub enum AuthorityError<StoreError, ProviderError> {
    Scope(ScopeError<ProviderError>),
    PlacementMap(ProviderError),
    MissingHostIdentity,
    WrongDeployment {
        expected: DeploymentId,
        observed: DeploymentId,
    },
    Reserve(ProviderError),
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
        cause: TransferError<StoreError>,
    },
    Confirm {
        epoch: HostingEpoch,
        reservation: Box<Assignment>,
        cause: ProviderError,
    },
    WrongClaim {
        reservation: Box<Assignment>,
        observed: Box<PlacementClaim>,
    },
    Observe(ProviderError),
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

pub(super) enum Cache<A: Hosted, Codec: EventCodec<A>> {
    Reload,
    Ready(AggregateRoot<A>),
    Quarantined(Arc<Quarantine<EventError<A, Codec>>>),
}

pub(super) struct Writer<A: Hosted, Codec: EventCodec<A>> {
    pub(super) claim: Claim,
    pub(super) floor: Option<Version>,
    pub(super) revision: PolicyRevision,
    pub(super) cache: Cache<A, Codec>,
}

impl<A: Hosted, Codec: EventCodec<A>> Writer<A, Codec> {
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

    pub(super) fn discard_behind_floor(&mut self) {
        if matches!(&self.cache, Cache::Ready(root) if root.version() < self.floor) {
            self.cache = Cache::Reload;
        }
    }
}
