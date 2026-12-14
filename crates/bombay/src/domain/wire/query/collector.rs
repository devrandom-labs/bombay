use core::fmt;
use core::mem;
use core::num::NonZeroUsize;
use std::collections::BTreeMap;

use crate::domain::auth::AuthorizationDenial;

use super::{
    DuplicateResponderPolicy, MilestoneMode, QueryLimits, ReadConsolidation, ResponderIdentity,
    ResponderKey,
};

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryCollectionError {
    /// Raw reply count exceeded [`QueryLimits::max_replies_per_query`] (`QUERY-04`).
    ReplyLimitExceeded,
    /// Two distinct verified responders answered the same single-target command (`QUERY-02`).
    DuplicateResponder,
    /// A single-target command (or read) received conflicting or duplicate terminal replies (`QUERY-02`).
    DuplicateTerminalReply,
    /// A single-target command received `Accepted` more than once (`QUERY-03`).
    DuplicateMilestone,
    /// A milestone arrived in an invalid order (e.g. `Accepted` after `Committed`, or `Denied` after `Accepted`).
    MilestoneOutOfOrder,
    /// An `Accepted` milestone arrived for a `FinalOnly` command or a `Read`/`FanOutRead` query.
    UnexpectedMilestone,
}

impl fmt::Display for QueryCollectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReplyLimitExceeded => {
                formatter.write_str("query reply stream exceeded configured reply inspection limit")
            }
            Self::DuplicateResponder => {
                formatter.write_str("multiple distinct responders answered a single-target query")
            }
            Self::DuplicateTerminalReply => {
                formatter.write_str("query received duplicate or conflicting terminal replies")
            }
            Self::DuplicateMilestone => {
                formatter.write_str("command received duplicate Accepted milestones")
            }
            Self::MilestoneOutOfOrder => {
                formatter.write_str("command reply milestones arrived out of order")
            }
            Self::UnexpectedMilestone => {
                formatter.write_str("query received an Accepted milestone when not requested")
            }
        }
    }
}

impl std::error::Error for QueryCollectionError {}

/// How the caller's reply stream ended (`QUERY-05`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamTermination {
    Closed,
    DeadlineExpired,
}

/// Whether a bounded read or fan-out drained all peers or stopped at a bound/deadline (`QUERY-04`, `QUERY-05`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectionCompleteness {
    Complete,
    ResponderBoundReached,
    DeadlineExpired,
}

/// Verified `Accepted` milestone bound to a responder (`QUERY-03`, `QUERY-05`, `QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcceptedMilestone {
    pub responder: ResponderIdentity,
}

/// Verified read or fan-out reply bound to its responder (`QUERY-03`, `QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponderReply<Output> {
    pub responder: ResponderIdentity,
    pub output: Output,
}

/// Verified denial bound to its responder (`QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponderDenial {
    pub responder: ResponderIdentity,
    pub denial: AuthorizationDenial,
}

/// Verified and grant-authorized reply frame fed into [`ReplyCollector`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VerifiedReplyFrame<Output> {
    Accepted {
        responder: ResponderIdentity,
    },
    Committed {
        responder: ResponderIdentity,
        output: Output,
    },
    Denied {
        responder: ResponderIdentity,
        denial: AuthorizationDenial,
    },
}

impl<Output> VerifiedReplyFrame<Output> {
    const fn responder(&self) -> &ResponderIdentity {
        match self {
            Self::Accepted { responder }
            | Self::Committed { responder, .. }
            | Self::Denied { responder, .. } => responder,
        }
    }
}

/// Raw reply observation fed into per-query [`ReplyCollector::observe`].
///
/// Every observation consumes [`QueryLimits::max_replies_per_query`] (replies `1..=max` are
/// evaluated; observation `max + 1` aborts with [`QueryCollectionError::ReplyLimitExceeded`]).
/// Preserves the first refusal `Cause` (Law 2 Authoritative-Fact Conservation).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReplyObservation<Output, Cause> {
    /// Cryptographically verified and grant/epoch-authorized reply frame.
    Verified(VerifiedReplyFrame<Output>),
    /// Cryptographically verified reply for this exact `RequestBinding` whose
    /// [`super::verify_responder_grant`] failed with `WrongResponder`, `EpochMismatch`, or `MissingEpoch`.
    ConflictingVerifiedResponder {
        responder: ResponderIdentity,
        cause: Cause,
    },
    /// Unverified, malformed, missing-proof, expired, or transport-failed reply.
    Refused(Cause),
}

/// Step directive returned by [`ReplyCollector::observe`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectorDecision {
    Continue,
    SettleNow,
    Abort(QueryCollectionError),
}

/// Settled single-target command outcome with optional `Accepted` milestone (`QUERY-03`, `QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectedCommand<Output> {
    pub accepted: Option<AcceptedMilestone>,
    pub responder: ResponderIdentity,
    pub output: Output,
}

/// Settled single-peer read outcome with completeness classification (`QUERY-03`, `QUERY-04`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectedRead<Output> {
    pub replies: Vec<ResponderReply<Output>>,
    pub completeness: CollectionCompleteness,
}

/// Settled outcome returned by [`ReplyCollector::finish`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CollectedQuery<Output> {
    Command(CollectedCommand<Output>),
    Read(CollectedRead<Output>),
    Denied {
        responder: ResponderIdentity,
        denial: AuthorizationDenial,
    },
}

/// Failure outcome returned by [`ReplyCollector::finish`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryFinishError<Cause> {
    IncompleteStream {
        accepted: AcceptedMilestone,
        termination: StreamTermination,
    },
    NoVerifiedReply {
        first_refusal: Option<Cause>,
        termination: StreamTermination,
        unverified_count: usize,
    },
    Conflict(QueryCollectionError),
}

#[derive(Debug)]
enum CommandCollectorState<Output> {
    Waiting,
    WaitingWithConflict {
        first: ResponderIdentity,
    },
    Accepted {
        accepted: AcceptedMilestone,
    },
    Committed {
        accepted: Option<AcceptedMilestone>,
        responder: ResponderIdentity,
        output: Output,
    },
    Denied {
        responder: ResponderIdentity,
        denial: AuthorizationDenial,
    },
}

#[derive(Debug)]
enum ReadCollectorState<Output> {
    First(Option<ResponderReply<Output>>),
    Latest(BTreeMap<ResponderKey, ResponderReply<Output>>),
    All(Vec<ResponderReply<Output>>),
    Denied {
        responder: ResponderIdentity,
        denial: AuthorizationDenial,
    },
}

#[derive(Debug)]
enum ActiveCollector<Output> {
    Command {
        milestones: MilestoneMode,
        duplicates: DuplicateResponderPolicy,
        progress: CommandCollectorState<Output>,
    },
    Read(ReadCollectorState<Output>),
}

#[derive(Debug)]
enum CollectorState<Output> {
    Active(ActiveCollector<Output>),
    Aborted(QueryCollectionError),
}

/// Per-query pure `sans-IO` reply-stream state machine (`Command` and single-peer `Read`).
///
/// Type-safe constructors ([`Self::command`] and [`Self::read`]) make passing `FanOutRead`
/// unrepresentable here; cross-peer fan-out aggregation lives in [`FanOutCollector`].
#[derive(Debug)]
pub struct ReplyCollector<Output, Cause> {
    limits: QueryLimits,
    inspected_replies: usize,
    unverified_count: usize,
    first_refusal: Option<Cause>,
    state: CollectorState<Output>,
}

const fn settle_or_continue(duplicates: DuplicateResponderPolicy) -> CollectorDecision {
    match duplicates {
        DuplicateResponderPolicy::FirstAuthoritative => CollectorDecision::SettleNow,
        DuplicateResponderPolicy::RefuseConflict => CollectorDecision::Continue,
    }
}

fn same_or_duplicate(
    incoming: &ResponderIdentity,
    first: &ResponderIdentity,
    same_error: QueryCollectionError,
) -> CollectorDecision {
    if incoming == first {
        CollectorDecision::Abort(same_error)
    } else {
        CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
    }
}

fn observe_active_conflict<Output, Cause>(
    active: &mut ActiveCollector<Output>,
    responder: ResponderIdentity,
    cause: Cause,
    unverified_count: &mut usize,
    first_refusal: &mut Option<Cause>,
) -> CollectorDecision {
    match active {
        ActiveCollector::Command {
            duplicates,
            progress,
            ..
        } => match progress {
            CommandCollectorState::Waiting => {
                *unverified_count = unverified_count.saturating_add(1);
                first_refusal.get_or_insert(cause);
                if *duplicates == DuplicateResponderPolicy::RefuseConflict {
                    *progress = CommandCollectorState::WaitingWithConflict { first: responder };
                }
                CollectorDecision::Continue
            }
            CommandCollectorState::WaitingWithConflict { first } => {
                if responder == *first {
                    *unverified_count = unverified_count.saturating_add(1);
                    CollectorDecision::Continue
                } else {
                    CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
                }
            }
            CommandCollectorState::Accepted { accepted } => {
                if responder == accepted.responder {
                    CollectorDecision::Continue
                } else {
                    CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
                }
            }
            CommandCollectorState::Committed {
                responder: first, ..
            }
            | CommandCollectorState::Denied {
                responder: first, ..
            } => same_or_duplicate(
                &responder,
                first,
                QueryCollectionError::DuplicateTerminalReply,
            ),
        },
        ActiveCollector::Read(_) => {
            *unverified_count = unverified_count.saturating_add(1);
            first_refusal.get_or_insert(cause);
            CollectorDecision::Continue
        }
    }
}

fn observe_command_verified<Output>(
    milestones: MilestoneMode,
    duplicates: DuplicateResponderPolicy,
    progress: &mut CommandCollectorState<Output>,
    frame: VerifiedReplyFrame<Output>,
) -> CollectorDecision {
    if matches!(frame, VerifiedReplyFrame::Accepted { .. })
        && milestones == MilestoneMode::FinalOnly
    {
        return CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone);
    }
    match (
        mem::replace(progress, CommandCollectorState::Waiting),
        frame,
    ) {
        (CommandCollectorState::WaitingWithConflict { first }, frame) => same_or_duplicate(
            frame.responder(),
            &first,
            QueryCollectionError::DuplicateTerminalReply,
        ),
        (CommandCollectorState::Waiting, VerifiedReplyFrame::Accepted { responder }) => {
            *progress = CommandCollectorState::Accepted {
                accepted: AcceptedMilestone { responder },
            };
            CollectorDecision::Continue
        }
        (
            CommandCollectorState::Accepted { accepted },
            VerifiedReplyFrame::Accepted { responder },
        ) => same_or_duplicate(
            &responder,
            &accepted.responder,
            QueryCollectionError::DuplicateMilestone,
        ),
        (
            CommandCollectorState::Committed {
                responder: first, ..
            }
            | CommandCollectorState::Denied {
                responder: first, ..
            },
            VerifiedReplyFrame::Accepted { responder },
        ) => same_or_duplicate(
            &responder,
            &first,
            QueryCollectionError::MilestoneOutOfOrder,
        ),
        (CommandCollectorState::Waiting, VerifiedReplyFrame::Committed { responder, output }) => {
            *progress = CommandCollectorState::Committed {
                accepted: None,
                responder,
                output,
            };
            settle_or_continue(duplicates)
        }
        (
            CommandCollectorState::Accepted { accepted },
            VerifiedReplyFrame::Committed { responder, output },
        ) => {
            if responder == accepted.responder {
                *progress = CommandCollectorState::Committed {
                    accepted: Some(accepted),
                    responder,
                    output,
                };
                settle_or_continue(duplicates)
            } else {
                CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
            }
        }
        (CommandCollectorState::Waiting, VerifiedReplyFrame::Denied { responder, denial }) => {
            *progress = CommandCollectorState::Denied { responder, denial };
            settle_or_continue(duplicates)
        }
        (
            CommandCollectorState::Accepted { accepted },
            VerifiedReplyFrame::Denied { responder, .. },
        ) => same_or_duplicate(
            &responder,
            &accepted.responder,
            QueryCollectionError::MilestoneOutOfOrder,
        ),
        (
            CommandCollectorState::Committed {
                responder: first, ..
            }
            | CommandCollectorState::Denied {
                responder: first, ..
            },
            VerifiedReplyFrame::Committed { responder, .. }
            | VerifiedReplyFrame::Denied { responder, .. },
        ) => same_or_duplicate(
            &responder,
            &first,
            QueryCollectionError::DuplicateTerminalReply,
        ),
    }
}

fn observe_read_verified<Output>(
    progress: &mut ReadCollectorState<Output>,
    frame: VerifiedReplyFrame<Output>,
) -> CollectorDecision {
    match frame {
        VerifiedReplyFrame::Accepted { .. } => {
            CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone)
        }
        VerifiedReplyFrame::Committed { responder, output } => {
            let reply = ResponderReply { responder, output };
            match progress {
                ReadCollectorState::First(slot) => {
                    if slot.is_none() {
                        *slot = Some(reply);
                    }
                    CollectorDecision::SettleNow
                }
                ReadCollectorState::Latest(map) => {
                    insert_latest_reply(map, reply);
                    CollectorDecision::Continue
                }
                ReadCollectorState::All(replies) => {
                    replies.push(reply);
                    CollectorDecision::Continue
                }
                ReadCollectorState::Denied { .. } => {
                    CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
                }
            }
        }
        VerifiedReplyFrame::Denied { responder, denial } => match progress {
            ReadCollectorState::First(None) => {
                *progress = ReadCollectorState::Denied { responder, denial };
                CollectorDecision::SettleNow
            }
            ReadCollectorState::Latest(map) if map.is_empty() => {
                *progress = ReadCollectorState::Denied { responder, denial };
                CollectorDecision::Continue
            }
            ReadCollectorState::All(replies) if replies.is_empty() => {
                *progress = ReadCollectorState::Denied { responder, denial };
                CollectorDecision::Continue
            }
            ReadCollectorState::Denied {
                responder: first, ..
            } => same_or_duplicate(
                &responder,
                first,
                QueryCollectionError::DuplicateTerminalReply,
            ),
            ReadCollectorState::First(Some(_))
            | ReadCollectorState::Latest(_)
            | ReadCollectorState::All(_) => {
                CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
            }
        },
    }
}

fn insert_latest_reply<Output>(
    map: &mut BTreeMap<ResponderKey, ResponderReply<Output>>,
    reply: ResponderReply<Output>,
) {
    let key = reply.responder.key();
    match map.get_mut(&key) {
        Some(existing) => {
            if reply.responder.epoch >= existing.responder.epoch {
                *existing = reply;
            }
        }
        None => {
            map.insert(key, reply);
        }
    }
}

impl<Output, Cause> ReplyCollector<Output, Cause> {
    /// Create a collector for a single-target command query (`QUERY-01..04`).
    #[must_use]
    pub const fn command(
        milestones: MilestoneMode,
        duplicates: DuplicateResponderPolicy,
        limits: QueryLimits,
    ) -> Self {
        Self {
            limits,
            inspected_replies: 0,
            unverified_count: 0,
            first_refusal: None,
            state: CollectorState::Active(ActiveCollector::Command {
                milestones,
                duplicates,
                progress: CommandCollectorState::Waiting,
            }),
        }
    }

    /// Create a collector for a single-peer idempotent read query (`QUERY-01..04`).
    #[must_use]
    pub const fn read(consolidation: ReadConsolidation, limits: QueryLimits) -> Self {
        let progress = match consolidation {
            ReadConsolidation::FirstVerified => ReadCollectorState::First(None),
            ReadConsolidation::LatestByResponder => ReadCollectorState::Latest(BTreeMap::new()),
            ReadConsolidation::None => ReadCollectorState::All(Vec::new()),
        };
        Self {
            limits,
            inspected_replies: 0,
            unverified_count: 0,
            first_refusal: None,
            state: CollectorState::Active(ActiveCollector::Read(progress)),
        }
    }

    /// Feed one raw reply observation into the state machine and return the next action.
    pub fn observe(&mut self, observation: ReplyObservation<Output, Cause>) -> CollectorDecision {
        let active = match &mut self.state {
            CollectorState::Aborted(error) => return CollectorDecision::Abort(*error),
            CollectorState::Active(active) => active,
        };
        self.inspected_replies = self.inspected_replies.saturating_add(1);
        if self.inspected_replies > self.limits.max_replies_per_query.get() {
            self.state = CollectorState::Aborted(QueryCollectionError::ReplyLimitExceeded);
            return CollectorDecision::Abort(QueryCollectionError::ReplyLimitExceeded);
        }
        let decision = match observation {
            ReplyObservation::Refused(cause) => {
                self.unverified_count = self.unverified_count.saturating_add(1);
                self.first_refusal.get_or_insert(cause);
                CollectorDecision::Continue
            }
            ReplyObservation::ConflictingVerifiedResponder { responder, cause } => {
                observe_active_conflict(
                    active,
                    responder,
                    cause,
                    &mut self.unverified_count,
                    &mut self.first_refusal,
                )
            }
            ReplyObservation::Verified(frame) => match active {
                ActiveCollector::Command {
                    milestones,
                    duplicates,
                    progress,
                } => observe_command_verified(*milestones, *duplicates, progress, frame),
                ActiveCollector::Read(progress) => observe_read_verified(progress, frame),
            },
        };
        if let CollectorDecision::Abort(error) = decision {
            self.state = CollectorState::Aborted(error);
        }
        decision
    }

    /// Settle the collector once the reply stream closes or the caller deadline expires.
    ///
    /// # Errors
    /// Returns [`QueryFinishError::Conflict`] if the collector aborted,
    /// [`QueryFinishError::IncompleteStream`] if a command received `Accepted` without a terminal
    /// `Committed` reply, or [`QueryFinishError::NoVerifiedReply`] preserving the first refusal.
    pub fn finish(
        self,
        termination: StreamTermination,
    ) -> Result<CollectedQuery<Output>, QueryFinishError<Cause>> {
        match self.state {
            CollectorState::Aborted(error) => Err(QueryFinishError::Conflict(error)),
            CollectorState::Active(ActiveCollector::Command { progress, .. }) => match progress {
                CommandCollectorState::Waiting
                | CommandCollectorState::WaitingWithConflict { .. } => {
                    Err(QueryFinishError::NoVerifiedReply {
                        first_refusal: self.first_refusal,
                        termination,
                        unverified_count: self.unverified_count,
                    })
                }
                CommandCollectorState::Accepted { accepted } => {
                    Err(QueryFinishError::IncompleteStream {
                        accepted,
                        termination,
                    })
                }
                CommandCollectorState::Committed {
                    accepted,
                    responder,
                    output,
                } => Ok(CollectedQuery::Command(CollectedCommand {
                    accepted,
                    responder,
                    output,
                })),
                CommandCollectorState::Denied { responder, denial } => {
                    Ok(CollectedQuery::Denied { responder, denial })
                }
            },
            CollectorState::Active(ActiveCollector::Read(progress)) => {
                let completeness = match termination {
                    StreamTermination::Closed => CollectionCompleteness::Complete,
                    StreamTermination::DeadlineExpired => CollectionCompleteness::DeadlineExpired,
                };
                let replies = match progress {
                    ReadCollectorState::Denied { responder, denial } => {
                        return Ok(CollectedQuery::Denied { responder, denial });
                    }
                    ReadCollectorState::First(slot) => slot.into_iter().collect(),
                    ReadCollectorState::Latest(map) => map.into_values().collect(),
                    ReadCollectorState::All(replies) => replies,
                };
                if replies.is_empty() {
                    Err(QueryFinishError::NoVerifiedReply {
                        first_refusal: self.first_refusal,
                        termination,
                        unverified_count: self.unverified_count,
                    })
                } else {
                    Ok(CollectedQuery::Read(CollectedRead {
                        replies,
                        completeness,
                    }))
                }
            }
        }
    }
}

/// Settled per-peer verified outcome fed into cross-peer [`FanOutCollector`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerFanOutOutcome<Output> {
    Replied(Vec<ResponderReply<Output>>),
    Denied(ResponderDenial),
}

/// Step directive returned by [`FanOutCollector::ingest`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FanOutDecision {
    /// Keep collecting from remaining peer tasks.
    Continue,
    /// Cross-peer bound or `FirstVerified` satisfied; abort remaining peer tasks without recording
    /// cancelled peers as failures.
    SettleNow,
}

/// Aggregated pure `sans-IO` fan-out outcome produced by [`FanOutCollector::finish`].
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectedFanOut<Output> {
    pub replies: Vec<ResponderReply<Output>>,
    pub denials: Vec<ResponderDenial>,
    pub completeness: CollectionCompleteness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FanOutProgress {
    Collecting,
    BoundReached,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BoundedReadMode {
    PreserveAll,
    LatestByResponder,
}

#[derive(Debug)]
enum RepliedSlot<Output> {
    PreserveAll(Vec<ResponderReply<Output>>),
    Latest(ResponderReply<Output>),
}

#[derive(Debug)]
enum FanOutSlot<Output> {
    Replied(RepliedSlot<Output>),
    Denied(ResponderDenial),
}

#[derive(Debug)]
enum FanOutState<Output> {
    FirstVerified {
        first_reply: Option<ResponderReply<Output>>,
        denials: BTreeMap<ResponderKey, ResponderDenial>,
    },
    Bounded {
        mode: BoundedReadMode,
        slots: BTreeMap<ResponderKey, FanOutSlot<Output>>,
    },
}

/// Cross-peer pure `sans-IO` fan-out aggregator isolating per-peer faults and enforcing
/// `max_responders` and [`ReadConsolidation`] across peers (`QUERY-01..05`).
#[derive(Debug)]
pub struct FanOutCollector<Output> {
    effective_cap: usize,
    limits: QueryLimits,
    progress: FanOutProgress,
    state: FanOutState<Output>,
}

impl<Output> FanOutCollector<Output> {
    /// Construct a new cross-peer fan-out collector bounded by `min(max_responders, limits.max_fan_out_responders)`.
    #[must_use]
    pub fn new(
        consolidation: ReadConsolidation,
        max_responders: NonZeroUsize,
        limits: QueryLimits,
    ) -> Self {
        let state = match consolidation {
            ReadConsolidation::FirstVerified => FanOutState::FirstVerified {
                first_reply: None,
                denials: BTreeMap::new(),
            },
            ReadConsolidation::None => FanOutState::Bounded {
                mode: BoundedReadMode::PreserveAll,
                slots: BTreeMap::new(),
            },
            ReadConsolidation::LatestByResponder => FanOutState::Bounded {
                mode: BoundedReadMode::LatestByResponder,
                slots: BTreeMap::new(),
            },
        };
        Self {
            effective_cap: max_responders
                .get()
                .min(limits.max_fan_out_responders.get()),
            limits,
            progress: FanOutProgress::Collecting,
            state,
        }
    }

    /// Ingest one settled peer's verified outcome; `remaining_peers` is the count of peer tasks
    /// still in flight so [`CollectionCompleteness::ResponderBoundReached`] vs
    /// [`CollectionCompleteness::Complete`] is classified accurately.
    pub fn ingest(
        &mut self,
        outcome: PeerFanOutOutcome<Output>,
        remaining_peers: usize,
    ) -> FanOutDecision {
        let bounds = FanOutBounds {
            effective_cap: self.effective_cap,
            max_fan_out: self.limits.max_fan_out_responders.get(),
            max_replies: self.limits.max_replies_per_query.get(),
            remaining_peers,
        };
        match &mut self.state {
            FanOutState::FirstVerified {
                first_reply,
                denials,
            } => ingest_first_verified(first_reply, denials, &mut self.progress, bounds, outcome),
            FanOutState::Bounded { mode, slots } => {
                ingest_bounded(*mode, slots, &mut self.progress, bounds, outcome)
            }
        }
    }

    /// Finalize the fan-out aggregation into replies, denials, and completeness status.
    pub fn finish(self, termination: StreamTermination) -> CollectedFanOut<Output> {
        let completeness = match (self.progress, termination) {
            (FanOutProgress::BoundReached, _) => CollectionCompleteness::ResponderBoundReached,
            (FanOutProgress::Collecting, StreamTermination::DeadlineExpired) => {
                CollectionCompleteness::DeadlineExpired
            }
            (FanOutProgress::Collecting, StreamTermination::Closed) => {
                CollectionCompleteness::Complete
            }
        };
        match self.state {
            FanOutState::FirstVerified {
                first_reply,
                denials,
            } => CollectedFanOut {
                replies: first_reply.into_iter().collect(),
                denials: denials.into_values().collect(),
                completeness,
            },
            FanOutState::Bounded { slots, .. } => {
                let mut replies = Vec::new();
                let mut denials = Vec::new();
                for slot in slots.into_values() {
                    match slot {
                        FanOutSlot::Replied(RepliedSlot::PreserveAll(mut items)) => {
                            replies.append(&mut items);
                        }
                        FanOutSlot::Replied(RepliedSlot::Latest(item)) => {
                            replies.push(item);
                        }
                        FanOutSlot::Denied(denial) => denials.push(denial),
                    }
                }
                CollectedFanOut {
                    replies,
                    denials,
                    completeness,
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct FanOutBounds {
    effective_cap: usize,
    max_fan_out: usize,
    max_replies: usize,
    remaining_peers: usize,
}

fn ingest_first_verified<Output>(
    first_reply: &mut Option<ResponderReply<Output>>,
    denials: &mut BTreeMap<ResponderKey, ResponderDenial>,
    progress: &mut FanOutProgress,
    bounds: FanOutBounds,
    outcome: PeerFanOutOutcome<Output>,
) -> FanOutDecision {
    if first_reply.is_some() {
        *progress = FanOutProgress::BoundReached;
        return FanOutDecision::SettleNow;
    }
    match outcome {
        PeerFanOutOutcome::Replied(replies) => {
            let mut iter = replies.into_iter();
            if let Some(first) = iter.next() {
                denials.remove(&first.responder.key());
                *first_reply = Some(first);
                if bounds.remaining_peers > 0 || iter.next().is_some() {
                    *progress = FanOutProgress::BoundReached;
                }
                FanOutDecision::SettleNow
            } else {
                FanOutDecision::Continue
            }
        }
        PeerFanOutOutcome::Denied(denial) => {
            let key = denial.responder.key();
            if !denials.contains_key(&key) {
                if denials.len() == bounds.max_fan_out {
                    *progress = FanOutProgress::BoundReached;
                } else {
                    denials.insert(key, denial);
                }
            }
            FanOutDecision::Continue
        }
    }
}

fn ingest_bounded<Output>(
    mode: BoundedReadMode,
    slots: &mut BTreeMap<ResponderKey, FanOutSlot<Output>>,
    progress: &mut FanOutProgress,
    bounds: FanOutBounds,
    outcome: PeerFanOutOutcome<Output>,
) -> FanOutDecision {
    if *progress == FanOutProgress::BoundReached {
        return FanOutDecision::SettleNow;
    }
    match outcome {
        PeerFanOutOutcome::Replied(incoming) => {
            for reply in incoming {
                let key = reply.responder.key();
                if let Some(slot) = slots.get_mut(&key) {
                    update_bounded_slot(slot, reply, bounds.max_replies);
                } else {
                    if slots.len() == bounds.effective_cap {
                        *progress = FanOutProgress::BoundReached;
                        return FanOutDecision::SettleNow;
                    }
                    let new_slot = match mode {
                        BoundedReadMode::PreserveAll => {
                            FanOutSlot::Replied(RepliedSlot::PreserveAll(vec![reply]))
                        }
                        BoundedReadMode::LatestByResponder => {
                            FanOutSlot::Replied(RepliedSlot::Latest(reply))
                        }
                    };
                    slots.insert(key, new_slot);
                }
            }
        }
        PeerFanOutOutcome::Denied(denial) => {
            let key = denial.responder.key();
            if !slots.contains_key(&key) {
                if slots.len() == bounds.effective_cap {
                    *progress = FanOutProgress::BoundReached;
                    return FanOutDecision::SettleNow;
                }
                slots.insert(key, FanOutSlot::Denied(denial));
            }
        }
    }
    if slots.len() == bounds.effective_cap && bounds.remaining_peers > 0 {
        *progress = FanOutProgress::BoundReached;
        FanOutDecision::SettleNow
    } else {
        FanOutDecision::Continue
    }
}

fn update_bounded_slot<Output>(
    slot: &mut FanOutSlot<Output>,
    reply: ResponderReply<Output>,
    max_replies: usize,
) {
    match slot {
        FanOutSlot::Replied(RepliedSlot::PreserveAll(existing)) => {
            if existing.len() < max_replies {
                existing.push(reply);
            }
        }
        FanOutSlot::Replied(RepliedSlot::Latest(existing)) => {
            if reply.responder.epoch >= existing.responder.epoch {
                *existing = reply;
            }
        }
        FanOutSlot::Denied(_) => {}
    }
}
