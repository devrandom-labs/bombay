//! Pre-publication launch failure and refusal outcomes.

use core::fmt;
use std::any::Any;
use std::error::Error;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind};

use behavior::{
    BehaviorMessage, BehaviorSettlements, Interpretation, InterpretationProgress, Never, Protocol,
    SourceCustody, User,
};
use bombay_address::ClaimError;
use bombay_engine::{ActionsOf, DriverError};
use tokio::task::JoinError;

use crate::ActorExecutionOutcome;
use crate::address::MailAddr;
use crate::local::LocalActivationRejection;
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::local::execution::LocalRetirementRequest;
use crate::local::ingress::in_service_order;
use crate::terminal::{ActorRetirementReport, LocalOutcome, RetirementNotificationError};
use crate::termination::{ActorFailureAssessment, Termination};

/// Failure before a launched actor publishes its live reference.
pub(crate) enum SpawnError<B, Descendants = ()>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    #[cfg_attr(
        not(feature = "durable"),
        allow(
            dead_code,
            reason = "only aggregate hosting constructs this variant outside tests"
        )
    )]
    AllocationRejected {
        behavior: B,
        reason: behavior::AllocationRejection,
    },
    InitializationRejected {
        behavior: B,
        error: B::Error,
        control: Vec<B::Event>,
        user: Vec<User<MailAddr, BehaviorMessage<B>>>,
        descendants: Descendants,
        capability_failures: Vec<JoinError>,
        additional_failures: Vec<DriverError<B::Error, LocalActivationRejection<MailAddr>>>,
        terminal_report: Option<Result<(), Termination<MailAddr>>>,
        retirement_failures: Vec<Box<dyn Any + Send>>,
        received_interpretation: Option<Interpretation<B::Settlements>>,
        received_source: Option<SourceCustody<B::Settlements>>,
        source_index: Option<usize>,
        acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
        unread_owner_cancellation: Option<()>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    InitializationPanicked {
        payload: Box<dyn Any + Send>,
        behavior: B,
        control: Vec<B::Event>,
        user: Vec<User<MailAddr, BehaviorMessage<B>>>,
        descendants: Descendants,
        capability_failures: Vec<JoinError>,
        additional_failures: Vec<DriverError<B::Error, LocalActivationRejection<MailAddr>>>,
        terminal_report: Option<Result<(), Termination<MailAddr>>>,
        retirement_failures: Vec<Box<dyn Any + Send>>,
        received_interpretation: Option<Interpretation<B::Settlements>>,
        received_source: Option<SourceCustody<B::Settlements>>,
        source_index: Option<usize>,
        acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
        unread_owner_cancellation: Option<()>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    HostRejected {
        behavior: B,
        initialization:
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>,
        error: ClaimError<MailAddr>,
        control: Vec<B::Event>,
        user: Vec<User<MailAddr, BehaviorMessage<B>>>,
        descendants: Descendants,
        capability_failures: Vec<JoinError>,
        additional_failures: Vec<DriverError<B::Error, LocalActivationRejection<MailAddr>>>,
        terminal_report: Option<Result<(), Termination<MailAddr>>>,
        retirement_failures: Vec<Box<dyn Any + Send>>,
        received_interpretation: Option<Interpretation<B::Settlements>>,
        received_source: Option<SourceCustody<B::Settlements>>,
        source_index: Option<usize>,
        acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
        unread_owner_cancellation: Option<()>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    BindingAbandoned {
        behavior: B,
        initialization:
            InterpretationProgress<ActionsOf<B>, B::InterpretationCustody, B::Settlements>,
        control: Vec<B::Event>,
        user: Vec<User<MailAddr, BehaviorMessage<B>>>,
        descendants: Descendants,
        capability_failures: Vec<JoinError>,
        additional_failures: Vec<DriverError<B::Error, LocalActivationRejection<MailAddr>>>,
        terminal_report: Option<Result<(), Termination<MailAddr>>>,
        retirement_failures: Vec<Box<dyn Any + Send>>,
        received_interpretation: Option<Interpretation<B::Settlements>>,
        received_source: Option<SourceCustody<B::Settlements>>,
        source_index: Option<usize>,
        acquired_ingress: Option<ControlFlow<LocalRetirementRequest, Option<B::Event>>>,
        unread_owner_cancellation: Option<()>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    Unpublished {
        outcome: LocalOutcome<B, Descendants>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    /// The executor returned no local outcome; its original task failure survives.
    ActorTaskFailed {
        error: JoinError,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    Panicked {
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
    Cancelled {
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    },
}

impl<B, Descendants> fmt::Debug for SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::AllocationRejected { .. } => "AllocationRejected",
            Self::InitializationRejected { .. } => "InitializationRejected",
            Self::InitializationPanicked { .. } => "InitializationPanicked",
            Self::HostRejected { .. } => "HostRejected",
            Self::BindingAbandoned { .. } => "BindingAbandoned",
            Self::Unpublished { .. } => "Unpublished",
            Self::ActorTaskFailed { .. } => "ActorTaskFailed",
            Self::Panicked { .. } => "Panicked",
            Self::Cancelled { .. } => "Cancelled",
        })
    }
}

impl<B, Descendants> fmt::Display for SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllocationRejected { .. } => {
                formatter.write_str("the actor address source rejected allocation")
            }
            Self::InitializationRejected { .. } => {
                formatter.write_str("the behavior rejected initialization")
            }
            Self::InitializationPanicked { .. } => {
                formatter.write_str("the behavior panicked during pure initialization")
            }
            Self::HostRejected { .. } => {
                formatter.write_str("the actor host rejected initialization")
            }
            Self::BindingAbandoned { .. } => {
                formatter.write_str("the actor's private binding was abandoned")
            }
            Self::Unpublished { .. } => formatter.write_str("the actor retired before publication"),
            Self::ActorTaskFailed { .. } => {
                formatter.write_str("the actor task failed before publishing its live reference")
            }
            Self::Panicked { .. } => formatter.write_str("actor initialization panicked"),
            Self::Cancelled { .. } => formatter.write_str("actor initialization was cancelled"),
        }
    }
}

impl<B, Descendants> Error for SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ActorTaskFailed { error, .. } => Some(error),
            Self::AllocationRejected { .. }
            | Self::InitializationRejected { .. }
            | Self::InitializationPanicked { .. }
            | Self::HostRejected { .. }
            | Self::BindingAbandoned { .. }
            | Self::Unpublished { .. }
            | Self::Panicked { .. }
            | Self::Cancelled { .. } => None,
        }
    }
}

/// The phase in which one actor failed to launch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaunchPhase {
    /// The actor's own initialization returned its error.
    InitializationRejected,
    /// The actor's initialization panicked.
    InitializationPanicked,
    /// The runtime could not claim the actor's allocated address.
    AddressRejected,
    /// The actor ended before publishing its reference.
    Unpublished,
    /// The actor's task failed outside its behavior.
    TaskFailed,
    /// The actor was cancelled before it started.
    Cancelled,
}

/// One failed launch after the runtime destroyed its retained native custody.
pub(crate) enum LaunchRefusal<B> {
    Unallocated {
        behavior: B,
        reason: behavior::AllocationRejection,
    },
    Retired {
        phase: LaunchPhase,
        retirement_report: ActorRetirementReport,
        termination_notification: Result<(), RetirementNotificationError>,
    },
}

/// How an actor retired whose launch failed after its allocation.
struct RetiredLaunch {
    phase: LaunchPhase,
    retirement_report: ActorRetirementReport,
    termination_notification: Result<(), RetirementNotificationError>,
}

impl<B, Descendants> SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    /// Classify this failure, then destroy the retained actor state.
    ///
    /// A panicking user destructor is caught and recorded as a found failure.
    pub(crate) fn into_refusal(self) -> LaunchRefusal<B> {
        let mut retained = match self {
            Self::AllocationRejected { behavior, reason } => {
                return LaunchRefusal::Unallocated { behavior, reason };
            }
            retained => retained,
        };
        let RetiredLaunch {
            phase,
            retirement_report,
            termination_notification,
        } = retained
            .take_retirement()
            .expect("only an unallocated launch has nothing to retire");
        let disposal = match catch_unwind(AssertUnwindSafe(|| drop(retained))) {
            Ok(()) => ActorFailureAssessment::NoFailuresFound,
            Err(_destructor_panic) => ActorFailureAssessment::FailuresFound,
        };
        LaunchRefusal::Retired {
            phase,
            retirement_report: retirement_report.with_failures(disposal),
            termination_notification,
        }
    }

    /// Take how the launched actor retired, or `None` when it was never allocated.
    const fn take_retirement(&mut self) -> Option<RetiredLaunch> {
        let (phase, retirement_report, termination_notification) = match self {
            Self::AllocationRejected { .. } => return None,
            Self::InitializationRejected {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::InitializationRejected,
                retirement_report,
                termination_notification,
            ),
            Self::InitializationPanicked {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::InitializationPanicked,
                retirement_report,
                termination_notification,
            ),
            Self::HostRejected {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::AddressRejected,
                retirement_report,
                termination_notification,
            ),
            Self::BindingAbandoned {
                retirement_report,
                termination_notification,
                ..
            }
            | Self::Unpublished {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::Unpublished,
                retirement_report,
                termination_notification,
            ),
            Self::ActorTaskFailed {
                retirement_report,
                termination_notification,
                ..
            }
            | Self::Panicked {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::TaskFailed,
                retirement_report,
                termination_notification,
            ),
            Self::Cancelled {
                retirement_report,
                termination_notification,
                ..
            } => (
                LaunchPhase::Cancelled,
                retirement_report,
                termination_notification,
            ),
        };
        Some(RetiredLaunch {
            phase,
            retirement_report: *retirement_report,
            termination_notification: core::mem::replace(termination_notification, Ok(())),
        })
    }
}

impl<B, Descendants> SpawnError<B, Descendants>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    #[expect(
        clippy::too_many_lines,
        reason = "one exhaustive owning phase/failure conversion preserves every original typed field; forwarding functions or aliases would only relocate the same conservation obligation"
    )]
    pub(crate) fn from_local(
        outcome: LocalOutcome<B, Descendants>,
        termination_notification: Result<(), RetirementNotificationError>,
        retirement_report: ActorRetirementReport,
    ) -> Self {
        let tasks = match &outcome {
            ActorExecutionOutcome::BehaviorFailed {
                residual: LocalResidual::Prepared { resources },
                ..
            }
            | ActorExecutionOutcome::InitializationPanicked {
                residual: LocalResidual::Prepared { resources },
                ..
            }
            | ActorExecutionOutcome::ActivationFailed {
                residual: LocalResidual::Uncommitted { resources, .. },
                ..
            } => Some(&resources.activation_tasks),
            _ => None,
        };
        if tasks.is_some_and(|tasks| !tasks.is_empty()) {
            return Self::Unpublished {
                outcome,
                termination_notification,
                retirement_report,
            };
        }
        // The joined report already combines both closed summaries. This existing
        // native conversion keeps every original state, event, action and cause.
        match outcome {
            ActorExecutionOutcome::BehaviorFailed {
                behavior,
                residual:
                    LocalResidual::Prepared {
                        resources:
                            RetirementResources {
                                operation_failures: _,
                                descendant_report: _,
                                ingress,
                                activation_tasks,
                                descendants,
                                capability_failures,
                                unread_owner_cancellation,
                                terminal_report,
                                mut retirement_failures,
                            },
                    },
                additional_failures,
                retirement_panics,
                error,
            } => {
                drop(activation_tasks);
                retirement_failures.extend(retirement_panics);
                Self::InitializationRejected {
                    termination_notification,
                    retirement_report,
                    behavior,
                    error,
                    control: ingress.control,
                    user: in_service_order(ingress.high, ingress.normal),
                    descendants,
                    capability_failures,
                    unread_owner_cancellation,
                    additional_failures,
                    terminal_report,
                    retirement_failures,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                }
            }
            ActorExecutionOutcome::InitializationPanicked {
                behavior,
                residual:
                    LocalResidual::Prepared {
                        resources:
                            RetirementResources {
                                operation_failures: _,
                                descendant_report: _,
                                ingress,
                                activation_tasks,
                                descendants,
                                capability_failures,
                                unread_owner_cancellation,
                                terminal_report,
                                mut retirement_failures,
                            },
                    },
                additional_failures,
                retirement_panics,
                payload,
            } => {
                drop(activation_tasks);
                retirement_failures.extend(retirement_panics);
                Self::InitializationPanicked {
                    termination_notification,
                    retirement_report,
                    behavior,
                    payload,
                    control: ingress.control,
                    user: in_service_order(ingress.high, ingress.normal),
                    descendants,
                    capability_failures,
                    unread_owner_cancellation,
                    additional_failures,
                    terminal_report,
                    retirement_failures,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                }
            }
            ActorExecutionOutcome::ActivationFailed {
                behavior,
                residual:
                    LocalResidual::Uncommitted {
                        startup_rejection: None,
                        initialization,
                        resources:
                            RetirementResources {
                                operation_failures: _,
                                descendant_report: _,
                                ingress,
                                activation_tasks,
                                descendants,
                                capability_failures,
                                unread_owner_cancellation,
                                terminal_report,
                                mut retirement_failures,
                            },
                    },
                additional_failures,
                retirement_panics,
                error: LocalActivationRejection::Address(error),
            } => {
                drop(activation_tasks);
                retirement_failures.extend(retirement_panics);
                Self::HostRejected {
                    termination_notification,
                    retirement_report,
                    behavior,
                    initialization,
                    error,
                    control: ingress.control,
                    user: in_service_order(ingress.high, ingress.normal),
                    descendants,
                    capability_failures,
                    unread_owner_cancellation,
                    additional_failures,
                    terminal_report,
                    retirement_failures,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                }
            }
            ActorExecutionOutcome::ActivationFailed {
                behavior,
                residual:
                    LocalResidual::Uncommitted {
                        startup_rejection: None,
                        initialization,
                        resources:
                            RetirementResources {
                                operation_failures: _,
                                descendant_report: _,
                                ingress,
                                activation_tasks,
                                descendants,
                                capability_failures,
                                unread_owner_cancellation,
                                terminal_report,
                                mut retirement_failures,
                            },
                    },
                additional_failures,
                retirement_panics,
                error: LocalActivationRejection::BindingAbandoned,
            } => {
                drop(activation_tasks);
                retirement_failures.extend(retirement_panics);
                Self::BindingAbandoned {
                    termination_notification,
                    retirement_report,
                    behavior,
                    initialization,
                    control: ingress.control,
                    user: in_service_order(ingress.high, ingress.normal),
                    descendants,
                    capability_failures,
                    unread_owner_cancellation,
                    additional_failures,
                    terminal_report,
                    retirement_failures,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                }
            }
            ActorExecutionOutcome::Panicked => Self::Panicked {
                termination_notification,
                retirement_report,
            },
            ActorExecutionOutcome::Cancelled => Self::Cancelled {
                termination_notification,
                retirement_report,
            },
            outcome => Self::Unpublished {
                outcome,
                termination_notification,
                retirement_report,
            },
        }
    }
}
