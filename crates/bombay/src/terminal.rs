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
            Ok(ActorExecutionOutcome::Completed {
                residual,
                additional_failures,
                completion,
                ..
            }) => {
                let report = residual.retirement_report();
                let completion_failures = match completion {
                    Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(
                        _,
                    )) => ActorFailureAssessment::FailuresFound,
                    Completion::Stopped
                    | Completion::Exhausted
                    | Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                        _,
                    )) => ActorFailureAssessment::NoFailuresFound,
                };
                let additional_failures = if additional_failures.is_empty() {
                    ActorFailureAssessment::NoFailuresFound
                } else {
                    ActorFailureAssessment::FailuresFound
                };
                report.with_failures(completion_failures.combine(additional_failures))
            }
            Ok(
                ActorExecutionOutcome::BehaviorFailed { residual, .. }
                | ActorExecutionOutcome::InitializationPanicked { residual, .. }
                | ActorExecutionOutcome::TransitionPanicked { residual, .. }
                | ActorExecutionOutcome::HostExecutionPanicked { residual, .. }
                | ActorExecutionOutcome::ActivationPanicked { residual, .. }
                | ActorExecutionOutcome::RetirementPanicked { residual, .. }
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
}

impl RetiredActor {
    pub(crate) const fn new(
        actor: &'static str,
        address: MailAddr,
        retirement: ActorRetirementReport,
        notifications: ActorNotificationReceipts,
        unread: UnreadMail,
        join_error: Option<JoinError>,
    ) -> Self {
        Self {
            actor,
            address,
            retirement,
            notifications,
            unread,
            join_error,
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
}

/// Joined retirement evidence of one entity or aggregate family the application hosted.
pub struct RetiredFamily {
    family: &'static str,
    definition: TypeId,
    metrics: EntityMetrics,
    retirement: ActorRetirementReport,
    evidence: Box<dyn Any + Send>,
}

impl RetiredFamily {
    pub(crate) fn new<Key: 'static, Id: Send + 'static>(
        family: &'static str,
        evidence: FamilyRetirement<Id>,
    ) -> Self {
        let settled = match evidence.shutdown() {
            EntityShutdown::Settled { .. } => ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
            EntityShutdown::AlreadyClaimed => ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
            EntityShutdown::Unsettled { .. } => ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound,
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
            .finish_non_exhaustive()
    }
}

/// Joined retirement evidence of everything one running application owned.
///
/// Actor rows keep registration order and family rows keep declaration order.
/// Each actor row already covers the descendants its actor created, so the
/// combined assessment covers the whole application.
#[must_use = "the application shutdown evidence must be inspected or explicitly discharged"]
#[derive(Debug)]
pub struct ShutdownReport {
    actors: Vec<RetiredActor>,
    families: Box<[RetiredFamily]>,
    internal_failures: ActorFailureAssessment,
}

impl Default for ShutdownReport {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl ShutdownReport {
    pub(crate) fn new(actors: Vec<RetiredActor>) -> Self {
        Self {
            actors,
            families: Box::default(),
            internal_failures: ActorFailureAssessment::NoFailuresFound,
        }
    }

    /// Attach every hosted entity or aggregate family's joined evidence.
    pub(crate) fn with_families(self, families: Vec<RetiredFamily>) -> Self {
        Self {
            families: families.into_boxed_slice(),
            ..self
        }
    }

    /// Record failures from internal runtime custodians or store fault monitors.
    pub(crate) fn with_internal_failures(self, internal_failures: ActorFailureAssessment) -> Self {
        Self {
            internal_failures,
            ..self
        }
    }

    /// Return a join failure to the row of the actor at `address`.
    pub(crate) fn restore_join_error(&mut self, address: MailAddr, error: JoinError) {
        if let Some(row) = self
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
        &self.actors
    }

    /// Every hosted entity or aggregate family's joined evidence, in registration order.
    #[must_use]
    pub fn families(&self) -> &[RetiredFamily] {
        &self.families
    }

    /// Failure assessment recorded across internal runtime custodians and store
    /// fault monitors.
    #[must_use]
    pub const fn internal_failures(&self) -> ActorFailureAssessment {
        self.internal_failures
    }

    /// Combine every actor's, family's, and internal custodian's assessment and
    /// notification results.
    pub fn assessment(&self) -> ActorRetirementReport {
        let actors = self.actors.iter().map(|actor| {
            let notifications = if actor.notifications.has_failures() {
                ActorFailureAssessment::FailuresFound
            } else {
                ActorFailureAssessment::NoFailuresFound
            };
            actor.retirement.with_failures(notifications)
        });
        let actors = actors.chain(self.families.iter().map(|family| family.retirement));
        actors.fold(
            ActorRetirementReport::new(RetirementAssessment::Established, self.internal_failures),
            ActorRetirementReport::combine,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::panic::panic_any;

    use behavior::{ActiveTurn, BehaviorActed, MessageProtocol, Never, NoBirths, NoSends, User};
    use bombay_engine::Completion;
    use communication::Drained;

    use super::{
        ActorNotificationReceipts, LocalOutcome, RetiredActor, RetirementNotificationError,
        ShutdownReport, UnreadMail,
    };
    use crate::ActorExecutionOutcome;
    use crate::MailAddr;
    use crate::local::environment::{LocalResidual, RetirementResources};
    use crate::local::execution::{ActivationTasks, LocalRetirementRequest};
    use crate::termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};

    struct RetiringActor;

    impl behavior::Behavior for RetiringActor {
        type Protocol = MessageProtocol<MailAddr, Never>;
        type Event = User<MailAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    #[tokio::test]
    async fn joined_report_preserves_primary_capability_failure_without_later_failures() {
        let task = tokio::spawn(async { panic_any(Box::new(vec![191_u64, 193])) });
        let error = task.await.expect_err("the actual capability task panics");
        let joined: Result<LocalOutcome<RetiringActor, ()>, _> =
            Ok(ActorExecutionOutcome::Completed {
                behavior: RetiringActor,
                completion: Completion::RetirementRequested(
                    LocalRetirementRequest::CapabilityFailed(error),
                ),
                additional_failures: Vec::new(),
                residual: LocalResidual::Retired {
                    interpretation: None,
                    source: None,
                    settlements: Vec::new(),
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                    resources: RetirementResources {
                        operation_failures: ActorFailureAssessment::Incomplete,
                        descendant_report: ActorRetirementReport::new(
                            RetirementAssessment::NotEstablished,
                            ActorFailureAssessment::Incomplete,
                        ),
                        ingress: Drained {
                            control: Vec::new(),
                            user: Vec::new(),
                        },
                        activation_tasks: ActivationTasks::new(),
                        descendants: (),
                        capability_failures: Vec::new(),
                        terminal_report: None,
                        retirement_failures: Vec::new(),
                        unread_owner_cancellation: None,
                    },
                },
            });
        let report = ActorRetirementReport::from_joined(&joined, &Ok(()));
        assert_eq!(report.failures(), ActorFailureAssessment::FailuresFound);
        // This synthetic native fixture cannot certify standard-owner retirement.
        assert_eq!(report.retirement(), RetirementAssessment::NotEstablished);
    }

    fn retired(
        retirement: ActorRetirementReport,
        notifications: ActorNotificationReceipts,
    ) -> RetiredActor {
        RetiredActor::new(
            "actor",
            MailAddr(7),
            retirement,
            notifications,
            UnreadMail::lost(),
            None,
        )
    }

    #[test]
    fn empty_shutdown_report_establishes_clean_retirement() {
        assert_eq!(
            ShutdownReport::default().assessment(),
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            )
        );
    }

    #[test]
    fn shutdown_report_combines_actor_and_notification_failures() {
        let clean = ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        );
        let mut actors = vec![retired(
            clean,
            ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            },
        )];
        let report = ShutdownReport::new(actors);
        assert_eq!(report.assessment(), clean);
        actors = report.actors;

        actors.push(retired(
            clean,
            ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Err(RetirementNotificationError::Panicked {
                    payload: Box::new(()),
                }),
            },
        ));
        let report = ShutdownReport::new(actors);
        assert_eq!(
            report.assessment(),
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::FailuresFound,
            )
        );
        actors = report.actors;

        actors.push(retired(
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete,
            ),
            ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            },
        ));
        let report = ShutdownReport::new(actors);
        assert_eq!(
            report.assessment(),
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound,
            )
        );
        assert_eq!(report.actors().len(), 3);
        assert_eq!(report.actors()[0].address(), MailAddr(7));
    }
}
