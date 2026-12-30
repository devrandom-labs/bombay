//! Joined retirement evidence of local actors and of one running application.

use core::any::TypeId;
use core::fmt;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};

use behavior::{Behavior, BehaviorAddr, BehaviorMessage, BehaviorSettlements, User};
use bombay_engine::Completion;

use tokio::sync::oneshot::error::RecvError;
use tokio::task::JoinError;

use crate::ActorExecutionOutcome;
use crate::address::MailAddr;
use crate::entity::{EntityMetrics, EntityShutdown, FamilyRetirement};
use crate::local::environment::{LocalActivationRejection, LocalResidual};
use crate::local::execution::LocalRetirementRequest;
use crate::observe::Publisher;
#[cfg(feature = "durable")]
use mnesis::Aggregate;

pub use crate::termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};

impl ActorRetirementReport {
    /// Inspect retained runtime evidence without invoking application policy.
    pub(crate) fn from_joined<B, Descendants>(
        joined: &Result<LocalOutcome<B, Descendants>, JoinError>,
        termination_notification: &Result<(), RetirementNotificationError>,
    ) -> Self
    where
        B: BehaviorSettlements,
    {
        let report = match joined {
            Ok(ActorExecutionOutcome::Completed { residual, .. }) => {
                let own = match OwnExecution::of_joined(joined) {
                    OwnExecution::Orderly | OwnExecution::EndedUnasked => {
                        ActorFailureAssessment::NoFailuresFound
                    }
                    OwnExecution::Faulted => ActorFailureAssessment::FailuresFound,
                };
                residual.retirement_report().with_failures(own)
            }
            Ok(
                ActorExecutionOutcome::BehaviorFailed { residual, .. }
                | ActorExecutionOutcome::InitializationPanicked { residual, .. }
                | ActorExecutionOutcome::TransitionPanicked { residual, .. }
                | ActorExecutionOutcome::HostExecutionPanicked { residual, .. }
                | ActorExecutionOutcome::ActivationPanicked { residual, .. }
                | ActorExecutionOutcome::InterpreterContractFailed { residual, .. }
                | ActorExecutionOutcome::ActivationFailed { residual, .. }
                | ActorExecutionOutcome::SettlementFailed { residual, .. },
            ) => residual
                .retirement_report()
                .with_failures(ActorFailureAssessment::FailuresFound),
            Ok(ActorExecutionOutcome::Panicked | ActorExecutionOutcome::Cancelled) | Err(_) => {
                Self::new(
                    RetirementAssessment::NotEstablished,
                    ActorFailureAssessment::FailuresFound,
                )
            }
        };
        if termination_notification.is_err() {
            report.with_failures(ActorFailureAssessment::FailuresFound)
        } else {
            report
        }
    }
}

/// How an actor's own execution ended, apart from the subtree it owned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OwnExecution {
    /// It stopped, ran out of senders or was cancelled by its owner, and failed nowhere after.
    Orderly,
    /// It ended in order before its owner asked it to retire: a supervisor or pool that
    /// gave up ends so, and so does an actor that stopped by its own design.
    EndedUnasked,
    /// It failed, panicked, lost its join, failed while it retired, or stopped naming a
    /// failure.
    Faulted,
}

impl OwnExecution {
    /// How the joined execution ended. Whether its owner had asked is the owner's to add.
    pub(crate) fn of_joined<B, Descendants>(
        joined: &Result<LocalOutcome<B, Descendants>, JoinError>,
    ) -> Self
    where
        B: BehaviorSettlements,
    {
        match joined {
            Ok(ActorExecutionOutcome::Completed {
                completion:
                    Completion::Stopped
                    | Completion::Exhausted
                    | Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(_)),
                additional_failures,
                retirement_panics,
                ..
            }) if additional_failures.is_empty() && retirement_panics.is_empty() => Self::Orderly,
            Ok(_) | Err(_) => Self::Faulted,
        }
    }
}

/// How cleanly an application, or one row of its [`ShutdownReport`], retired.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownStanding {
    /// Everything retired and no failure was recorded.
    Clean,
    /// Everything retired, and every recorded descendant failure was replaced by an
    /// established successor under an active supervisor that itself ended in order (an
    /// unreplaced child crash or failed initial child startup stands [`Self::Unclean`]).
    RecoveredSupervisionFailuresOnly,
    /// Something failed without being contained, or did not establish its retirement.
    Unclean,
}

impl ShutdownStanding {
    const fn combine(self, later: Self) -> Self {
        match (self, later) {
            (Self::Unclean, _) | (_, Self::Unclean) => Self::Unclean,
            (Self::RecoveredSupervisionFailuresOnly, _)
            | (_, Self::RecoveredSupervisionFailuresOnly) => Self::RecoveredSupervisionFailuresOnly,
            (Self::Clean, Self::Clean) => Self::Clean,
        }
    }

    /// The standing of a row that contains no failure of another: clean or not.
    const fn of_uncontained(report: ActorRetirementReport) -> Self {
        match (report.retirement(), report.failures()) {
            (RetirementAssessment::Established, ActorFailureAssessment::NoFailuresFound) => {
                Self::Clean
            }
            (RetirementAssessment::Established | RetirementAssessment::NotEstablished, _) => {
                Self::Unclean
            }
        }
    }
}

/// Whether a hosted store failed closed while the application ran.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StoreStanding {
    Sound,
    #[cfg(feature = "durable")]
    Faulted,
}

/// Original results from the actor's two distinct notification stages.
///
/// These coexist with the native actor result. Publication can commit its fact
/// and then encounter an observer panic; a fault does not retract that fact.
#[must_use = "the original actor notification results must be inspected or explicitly discharged"]
#[derive(Debug)]
pub struct ActorNotificationReceipts {
    /// Publication of ordinary actor termination, before final task settlement.
    pub termination: Result<(), RetirementNotificationError>,
    /// Publication of the joined actor-retirement report.
    pub retirement: Result<(), RetirementNotificationError>,
}

impl ActorNotificationReceipts {
    pub(crate) fn has_failures(&self) -> bool {
        self.termination.is_err() || self.retirement.is_err()
    }
}

pub(crate) fn publish_retirement_report(
    publisher: Publisher<ActorRetirementReport>,
    report: ActorRetirementReport,
) -> Result<(), RetirementNotificationError> {
    catch_unwind(AssertUnwindSafe(|| publisher.complete(report)))
        .map_err(|payload| RetirementNotificationError::Panicked { payload })
}

/// The original failure of publishing an actor lifecycle notification.
///
/// An observer's panic does not retract a fact already committed by Observe.
/// This error retains the original cause separately from the actor's native
/// result. A closed receipt means its producer did not transfer a result;
/// it does not establish whether publication succeeded.
#[derive(thiserror::Error)]
pub enum RetirementNotificationError {
    /// A notification resumed the original panic from an observer.
    #[error("an actor notification observer panicked")]
    Panicked {
        /// The original panic allocation, without cloning or conversion.
        payload: Box<dyn Any + Send>,
    },
    /// The actual notification-result sender disappeared before transfer.
    #[error("the actor notification receipt closed: {error}")]
    ReceiptClosed {
        /// The original error returned by the owning oneshot receiver.
        #[source]
        error: RecvError,
    },
}

impl fmt::Debug for RetirementNotificationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked { .. } => formatter.debug_struct("Panicked").finish_non_exhaustive(),
            Self::ReceiptClosed { error } => formatter
                .debug_struct("ReceiptClosed")
                .field("error", error)
                .finish(),
        }
    }
}

pub(crate) type LocalOutcome<B, Descendants> = ActorExecutionOutcome<
    B,
    LocalResidual<B, User<BehaviorAddr<B>, BehaviorMessage<B>>, Descendants>,
    <B as Behavior>::Error,
    LocalActivationRejection<BehaviorAddr<B>>,
    LocalRetirementRequest,
>;

/// The messages an actor's mailbox still held unread when it retired.
///
/// Dropping it never unwinds: a panicking message destructor is contained.
pub(crate) struct UnreadMail {
    count: usize,
    messages: Option<Box<dyn Any + Send>>,
}

impl UnreadMail {
    /// Keep the unread messages after retirement settled what it could.
    ///
    /// `count` is how many messages the mailbox held before settlement.
    pub(crate) fn new<Message: Send + 'static>(
        count: usize,
        messages: Vec<User<MailAddr, Message>>,
    ) -> Self {
        Self {
            count,
            messages: Some(Box::new(messages)),
        }
    }

    /// No mailbox evidence: the actor's join was lost before its drain.
    pub(crate) const fn lost() -> Self {
        Self {
            count: 0,
            messages: None,
        }
    }
}

impl Drop for UnreadMail {
    fn drop(&mut self) {
        if let Some(messages) = self.messages.take() {
            // A user message destructor must not unwind application shutdown.
            drop(catch_unwind(AssertUnwindSafe(move || drop(messages))));
        }
    }
}

impl fmt::Debug for UnreadMail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnreadMail")
            .field("count", &self.count)
            .finish_non_exhaustive()
    }
}

/// Joined retirement evidence of one actor the application registered.
#[derive(Debug)]
pub struct RetiredActor {
    actor: &'static str,
    address: MailAddr,
    retirement: ActorRetirementReport,
    notifications: ActorNotificationReceipts,
    unread: UnreadMail,
    join_error: Option<JoinError>,
    own: OwnExecution,
}

impl RetiredActor {
    pub(crate) const fn new(
        actor: &'static str,
        address: MailAddr,
        retirement: ActorRetirementReport,
        notifications: ActorNotificationReceipts,
        unread: UnreadMail,
        join_error: Option<JoinError>,
        own: OwnExecution,
    ) -> Self {
        Self {
            actor,
            address,
            retirement,
            notifications,
            unread,
            join_error,
            own,
        }
    }

    /// The registered actor's Rust type name.
    #[must_use]
    pub const fn actor(&self) -> &'static str {
        self.actor
    }

    /// The address the application allocated for this actor.
    #[must_use]
    pub const fn address(&self) -> MailAddr {
        self.address
    }

    /// The joined assessment of this actor and every descendant it created.
    pub const fn retirement(&self) -> ActorRetirementReport {
        self.retirement
    }

    /// The original results of this actor's two notification stages.
    #[must_use]
    pub const fn notifications(&self) -> &ActorNotificationReceipts {
        &self.notifications
    }

    /// How many messages this actor's mailbox still held, unread, when it
    /// retired.
    ///
    /// Every one was admitted and never handled. Zero also when the runtime
    /// lost the actor's join before its mailbox drained; [`Self::join_error`]
    /// then reports that loss.
    #[must_use]
    pub const fn unread_count(&self) -> usize {
        self.unread.count
    }

    /// The unread messages, when `Message` is this actor's message type.
    ///
    /// An actor written with `#[bombay::actor]` methods has already answered
    /// each unread call with `LocalCallError::Unread`;
    /// its calls stay here without their reply. A pool's outcome settler
    /// consumes the outcomes it settles, so only [`Self::unread_count`]
    /// counts them.
    #[must_use]
    pub fn unread<Message: 'static>(&self) -> Option<&[User<MailAddr, Message>]> {
        self.unread
            .messages
            .as_ref()?
            .downcast_ref::<Vec<User<MailAddr, Message>>>()
            .map(Vec::as_slice)
    }

    /// The runtime's original join failure of this actor's task, if any.
    ///
    /// The join failure that `ShutdownError::Unjoined`
    /// reports travels in that error instead.
    #[must_use]
    pub const fn join_error(&self) -> Option<&JoinError> {
        self.join_error.as_ref()
    }

    /// How cleanly this actor and the subtree it owned retired.
    ///
    /// [`ShutdownStanding::RecoveredSupervisionFailuresOnly`] when this actor still ran
    /// when shutdown asked it to stop and then stopped in order, both notifications were
    /// published and its subtree retired, and every failed descendant had been replaced by an
    /// established successor before shutdown (so [`ActorRetirementReport::unrecovered_failures`]
    /// is [`ActorFailureAssessment::NoFailuresFound`]). A supervisor or pool that spent its
    /// restarts, or left a failed child unreplaced, stands [`ShutdownStanding::Unclean`].
    #[must_use]
    pub fn standing(&self) -> ShutdownStanding {
        if self.join_error.is_some()
            || self.notifications.has_failures()
            || self.retirement.retirement() == RetirementAssessment::NotEstablished
            || self.retirement.unrecovered_failures() != ActorFailureAssessment::NoFailuresFound
        {
            return ShutdownStanding::Unclean;
        }
        match (self.own, self.retirement.failures()) {
            (
                OwnExecution::Orderly | OwnExecution::EndedUnasked,
                ActorFailureAssessment::NoFailuresFound,
            ) => ShutdownStanding::Clean,
            (OwnExecution::Orderly, ActorFailureAssessment::FailuresFound) => {
                ShutdownStanding::RecoveredSupervisionFailuresOnly
            }
            (OwnExecution::EndedUnasked, ActorFailureAssessment::FailuresFound)
            | (OwnExecution::Faulted, _)
            | (_, ActorFailureAssessment::Incomplete) => ShutdownStanding::Unclean,
        }
    }
}

/// Joined retirement evidence of one entity or aggregate family the application hosted.
pub struct RetiredFamily {
    family: &'static str,
    definition: TypeId,
    metrics: EntityMetrics,
    retirement: ActorRetirementReport,
    abandoned_tasks: Option<usize>,
    evidence: Box<dyn Any + Send>,
}

impl RetiredFamily {
    pub(crate) fn new<Key: 'static, Id: Send + 'static>(
        family: &'static str,
        evidence: FamilyRetirement<Id>,
    ) -> Self {
        let (settled, abandoned_tasks) = match evidence.shutdown() {
            EntityShutdown::Settled { .. } => (
                ActorRetirementReport::new(
                    RetirementAssessment::Established,
                    ActorFailureAssessment::NoFailuresFound,
                ),
                None,
            ),
            EntityShutdown::AlreadyClaimed => (UNFINISHED, None),
            EntityShutdown::Abandoned { aborted } => (UNFINISHED, Some(*aborted)),
            EntityShutdown::Unsettled { .. } => (
                ActorRetirementReport::new(
                    RetirementAssessment::NotEstablished,
                    ActorFailureAssessment::FailuresFound,
                ),
                None,
            ),
        };
        let disposal = match evidence.disposal_failure() {
            None => ActorFailureAssessment::NoFailuresFound,
            Some(_destructor_panic) => ActorFailureAssessment::FailuresFound,
        };
        Self {
            family,
            definition: TypeId::of::<Key>(),
            metrics: *evidence.metrics(),
            retirement: settled.with_failures(disposal),
            abandoned_tasks,
            evidence: Box::new(evidence),
        }
    }

    /// The family definition's Rust type name.
    #[must_use]
    pub const fn family(&self) -> &'static str {
        self.family
    }

    /// The metrics captured when the family shut down.
    #[must_use]
    pub const fn metrics(&self) -> &EntityMetrics {
        &self.metrics
    }

    /// Whether every incarnation settled, and whether any failure was found.
    pub const fn retirement(&self) -> ActorRetirementReport {
        self.retirement
    }

    /// How many lifecycle tasks were aborted without being joined, when the
    /// family was abandoned at the shutdown deadline. What they had finished
    /// is not known.
    #[must_use]
    pub const fn abandoned_tasks(&self) -> Option<usize> {
        self.abandoned_tasks
    }

    /// How cleanly this family retired: clean only when every member settled and no
    /// failure was recorded. A family supervises nothing, so it contains no failure.
    #[must_use]
    pub const fn standing(&self) -> ShutdownStanding {
        ShutdownStanding::of_uncontained(self.retirement)
    }

    /// The complete typed shutdown evidence, when `Key` is this family's key type.
    #[must_use]
    pub fn typed_evidence<Key: 'static, Id: Send + 'static>(
        &self,
    ) -> Option<&FamilyRetirement<Id>> {
        if self.definition == TypeId::of::<Key>() {
            self.evidence.downcast_ref()
        } else {
            None
        }
    }

    /// The complete typed shutdown evidence, when `A` is this family's aggregate.
    #[cfg(feature = "durable")]
    #[must_use]
    pub fn evidence<A: Aggregate + 'static>(&self) -> Option<&FamilyRetirement<A::Id>> {
        self.typed_evidence::<A, A::Id>()
    }
}

impl fmt::Debug for RetiredFamily {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RetiredFamily")
            .field("family", &self.family)
            .field("metrics", &self.metrics)
            .field("retirement", &self.retirement)
            .field("abandoned_tasks", &self.abandoned_tasks)
            .finish_non_exhaustive()
    }
}

/// Why a projection, sink, saga or job queue stopped following the log.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub enum FollowerEndKind {
    /// Shutdown asked it to stop.
    StopRequested,
    /// Another process took over its checkpoint.
    Superseded,
    /// Its store failed.
    StoreFault,
    /// Its projector, sink, codec or source returned an error.
    ReadSide,
    /// Its projector, sink or source panicked.
    Panicked,
}

/// One retired log follower.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetiredFollower {
    label: &'static str,
    end: Option<FollowerEndKind>,
    standing: ShutdownStanding,
}

#[cfg(feature = "durable")]
impl RetiredFollower {
    /// `custodian` is the joined assessment of the actor that ran the follower.
    pub(crate) const fn new(
        label: &'static str,
        end: Option<FollowerEndKind>,
        custodian: ActorRetirementReport,
    ) -> Self {
        Self {
            label,
            end,
            standing: match custodian.failures() {
                ActorFailureAssessment::NoFailuresFound => ShutdownStanding::Clean,
                ActorFailureAssessment::FailuresFound | ActorFailureAssessment::Incomplete => {
                    ShutdownStanding::Unclean
                }
            },
        }
    }

    /// The type name the follower was registered by.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        self.label
    }

    /// Why it ended. `None` when it ended without recording a reason.
    #[must_use]
    pub const fn end(&self) -> Option<FollowerEndKind> {
        self.end
    }

    /// How cleanly it retired: unclean when its store failed, its read side panicked or
    /// refused for good, or its final checkpoint failed.
    #[must_use]
    pub const fn standing(&self) -> ShutdownStanding {
        self.standing
    }
}

/// The phases an application retires in, first to last.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetirementPhase {
    /// The mesh: its routes before everything else, and its session after everything else.
    Mesh,
    /// The registered and launched actors.
    Actors,
    /// Projections, sinks, sagas and job queues reading the log.
    Followers,
    /// Virtual actor, aggregate and durable state families.
    Families,
    /// State tables, once every writer has retired.
    StateTables,
}

/// One entry the [`ShutdownBudget`](crate::ShutdownBudget) ran out on.
///
/// The application stopped waiting for it. An actor that never yields keeps
/// running, detached, until its runtime ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AbandonedEntry {
    label: &'static str,
    phase: RetirementPhase,
    unanswered: usize,
}

impl AbandonedEntry {
    pub(crate) const fn new(
        label: &'static str,
        phase: RetirementPhase,
        unanswered: usize,
    ) -> Self {
        Self {
            label,
            phase,
            unanswered,
        }
    }

    /// The registered type's name.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        self.label
    }

    /// The phase the entry was retiring in.
    #[must_use]
    pub const fn phase(&self) -> RetirementPhase {
        self.phase
    }

    /// The operations it had started and could not finish: a state table's
    /// store calls or a family's lifecycle tasks. Zero for an actor or a
    /// follower, which count none.
    #[must_use]
    pub const fn unanswered(&self) -> usize {
        self.unanswered
    }
}

/// Retirement that ended before its evidence was complete.
const UNFINISHED: ActorRetirementReport = ActorRetirementReport::new(
    RetirementAssessment::NotEstablished,
    ActorFailureAssessment::Incomplete,
);

/// Joined retirement evidence of everything one running application owned.
///
/// Actor rows keep registration order and family rows keep declaration order.
/// Each actor row already covers the descendants its actor created, so the
/// combined assessment covers the whole application.
#[must_use = "the application shutdown evidence must be inspected or explicitly discharged"]
#[derive(Debug)]
pub struct ShutdownReport {
    // Behind one pointer, so the errors that carry a report stay small.
    joined: Box<JoinedEvidence>,
    internal_failures: ActorFailureAssessment,
    store: StoreStanding,
}

#[derive(Debug, Default)]
struct JoinedEvidence {
    actors: Vec<RetiredActor>,
    families: Box<[RetiredFamily]>,
    #[cfg(feature = "durable")]
    followers: Box<[RetiredFollower]>,
    abandoned: Box<[AbandonedEntry]>,
}

impl Default for ShutdownReport {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl ShutdownReport {
    pub(crate) fn new(actors: Vec<RetiredActor>) -> Self {
        Self {
            joined: Box::new(JoinedEvidence {
                actors,
                ..JoinedEvidence::default()
            }),
            internal_failures: ActorFailureAssessment::NoFailuresFound,
            store: StoreStanding::Sound,
        }
    }

    /// Attach every hosted entity or aggregate family's joined evidence.
    pub(crate) fn with_families(mut self, families: Vec<RetiredFamily>) -> Self {
        self.joined.families = families.into_boxed_slice();
        self
    }

    /// Attach every joined log follower and why it ended.
    #[cfg(feature = "durable")]
    pub(crate) fn with_followers(mut self, followers: Vec<RetiredFollower>) -> Self {
        self.joined.followers = followers.into_boxed_slice();
        self
    }

    /// Name every entry that had not retired when its deadline passed.
    pub(crate) fn with_abandoned(mut self, abandoned: Vec<AbandonedEntry>) -> Self {
        self.joined.abandoned = abandoned.into_boxed_slice();
        self
    }

    /// Name one more entry that had not retired when its deadline passed.
    pub(crate) fn abandon(&mut self, entry: AbandonedEntry) {
        let mut abandoned = core::mem::take(&mut self.joined.abandoned).into_vec();
        abandoned.push(entry);
        self.joined.abandoned = abandoned.into_boxed_slice();
    }

    /// Record failures from internal runtime custodians or store fault monitors.
    pub(crate) fn with_internal_failures(self, internal_failures: ActorFailureAssessment) -> Self {
        Self {
            internal_failures,
            ..self
        }
    }

    /// Record whether a hosted store had failed closed before the retirement began.
    pub(crate) fn with_store(self, store: StoreStanding) -> Self {
        Self { store, ..self }
    }

    /// Return a join failure to the row of the actor at `address`.
    pub(crate) fn restore_join_error(&mut self, address: MailAddr, error: JoinError) {
        if let Some(row) = self
            .joined
            .actors
            .iter_mut()
            .find(|actor| actor.address == address)
        {
            row.join_error = Some(error);
        }
    }

    /// Every registered actor's joined evidence, in registration order.
    #[must_use]
    pub fn actors(&self) -> &[RetiredActor] {
        &self.joined.actors
    }

    /// Every hosted entity or aggregate family's joined evidence, in registration order.
    #[must_use]
    pub fn families(&self) -> &[RetiredFamily] {
        &self.joined.families
    }

    /// Every joined log follower and why it ended, in registration order.
    #[cfg(feature = "durable")]
    #[must_use]
    pub fn followers(&self) -> &[RetiredFollower] {
        &self.joined.followers
    }

    /// Every entry that had not retired when its deadline passed. Such an entry
    /// makes the shutdown unclean: nothing here says that it stopped.
    #[must_use]
    pub fn abandoned(&self) -> &[AbandonedEntry] {
        &self.joined.abandoned
    }

    /// Failure assessment recorded across internal runtime custodians and store
    /// fault monitors.
    #[must_use]
    pub const fn internal_failures(&self) -> ActorFailureAssessment {
        self.internal_failures
    }

    /// Combine every actor's, family's, and internal custodian's assessment and
    /// notification results. An abandoned entry leaves retirement unestablished.
    pub fn assessment(&self) -> ActorRetirementReport {
        let actors = self.joined.actors.iter().map(|actor| {
            let notifications = if actor.notifications.has_failures() {
                ActorFailureAssessment::FailuresFound
            } else {
                ActorFailureAssessment::NoFailuresFound
            };
            actor.retirement.with_failures(notifications)
        });
        let families = self.joined.families.iter().map(|family| family.retirement);
        let abandoned = self.joined.abandoned.iter().map(|_unjoined| UNFINISHED);
        actors.chain(families).chain(abandoned).fold(
            ActorRetirementReport::new(RetirementAssessment::Established, self.internal_failures),
            ActorRetirementReport::combine,
        )
    }

    /// How cleanly the whole application retired.
    ///
    /// [`ShutdownStanding::Unclean`] when a hosted store had failed closed, an entry was
    /// abandoned at its deadline, an internal custodian failed, or any row is unclean.
    /// Otherwise [`ShutdownStanding::RecoveredSupervisionFailuresOnly`] when an actor row
    /// contained a failure of its own subtree, and [`ShutdownStanding::Clean`] when none did.
    ///
    /// [`RunningApp::shutdown`](crate::RunningApp::shutdown) succeeds only on
    /// [`ShutdownStanding::Clean`]. Shutdown after an operating-system signal, such as
    /// [`RunningApp::run_until_shutdown_signal`](crate::RunningApp::run_until_shutdown_signal),
    /// also accepts [`ShutdownStanding::RecoveredSupervisionFailuresOnly`].
    #[must_use]
    pub fn standing(&self) -> ShutdownStanding {
        if self.store != StoreStanding::Sound
            || !self.joined.abandoned.is_empty()
            || self.internal_failures != ActorFailureAssessment::NoFailuresFound
        {
            return ShutdownStanding::Unclean;
        }
        let actors = self.joined.actors.iter().map(RetiredActor::standing);
        let families = self.joined.families.iter().map(RetiredFamily::standing);
        #[cfg(feature = "durable")]
        let families = families.chain(self.joined.followers.iter().map(RetiredFollower::standing));
        actors
            .chain(families)
            .fold(ShutdownStanding::Clean, ShutdownStanding::combine)
    }
}

#[cfg(test)]
#[path = "../tests/terminal_whitebox/mod.rs"]
mod tests;
