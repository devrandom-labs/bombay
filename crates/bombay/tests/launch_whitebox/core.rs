use crate::local::environment::RetirementResources;
use crate::terminal::{ActorFailureAssessment, RetirementAssessment};
use std::any::Any;
use std::convert::Infallible;
use std::error::Error as StdError;
use std::future::pending;
use std::panic::resume_unwind;
use std::ptr;
use std::sync::Arc;

use behavior::{
    ActionSettlement, Actions, BehaviorActed, Creations, EventLayer, InitializationTurn,
    InterpretationProgress, MessageProtocol, Never, NoBirths, NoSends, SettlementStatus, User,
};
use behavior_actors::{Crash, ShutdownRequested};
use bombay_address::ClaimError;
use bombay_engine::{ActionsOf, Completion};
use communication::{Config, Drained};

use super::*;
use crate::MailAddr;
use crate::local::execution::ActivationTasks;

struct RootProbe {
    terminal_marker: u8,
}

fn ignore_root_actions(_: &ActionsOf<RootProbe>) {}

impl Behavior for RootProbe {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, Never>>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        self.terminal_marker = 19;
        Ok(Actions::stop())
    }

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(_) => Ok(Actions::stop()),
            EventLayer::Inner(user) => match user.message {},
        }
    }
}

#[test]
fn spawn_error_names_the_exact_startup_failure() {
    let failure = SpawnError::<RootProbe>::Panicked {
        termination_notification: Ok(()),
        retirement_report: ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound,
        ),
    };
    assert_eq!(format!("{failure:?}"), "Panicked");
    assert_eq!(failure.to_string(), "actor initialization panicked");
}

#[test]
fn owner_cancellation_request_and_disarm_transfer_distinct_authority() {
    let (request_sender, mut requested) = oneshot::channel();
    let mut request_authority = OwnerCancellationAuthority::new(request_sender);
    request_authority.request();
    assert!(matches!(requested.try_recv(), Ok(OwnerCancellation)));

    let (disarm_sender, mut disarmed) = oneshot::channel();
    let mut disarm_authority = OwnerCancellationAuthority::new(disarm_sender);
    disarm_authority.disarm();
    drop(disarm_authority);
    assert!(matches!(
        disarmed.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
}

#[tokio::test]
async fn startup_failure_retains_original_native_payload_lifetime() {
    let payload = Box::new(Arc::new(vec![173_u64, 179, 181]));
    let payload_identity: *const (dyn Any + Send) = payload.as_ref();
    let retained = Arc::downgrade(payload.as_ref());
    let (cancellation, request) = oneshot::channel();
    let task: JoinHandle<LocalOutcome<RootProbe, ()>> = tokio::spawn(async move {
        resume_unwind(payload);
    });
    let original_task = task.id();
    println!(
        "original native startup task: {original_task:?}, cause: {:p}",
        payload_identity.cast::<()>(),
    );
    let failure = startup_failure(task, OwnerCancellationAuthority::new(cancellation), {
        let (publication, receipt) = oneshot::channel();
        drop(publication);
        receipt
    })
    .await;
    let cancellation_request = request.await;
    assert!(cancellation_request.is_err());
    assert_eq!(retained.strong_count(), 1);
    assert!(StdError::source(&failure).is_some());
    let SpawnError::ActorTaskFailed {
        error: task_failure,
        termination_notification,
        retirement_report,
    } = failure
    else {
        panic!("startup returns its original executor failure");
    };
    assert_eq!(
        retirement_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound
        )
    );
    assert!(matches!(
        termination_notification,
        Err(RetirementNotificationError::ReceiptClosed { .. })
    ));
    assert_eq!(task_failure.id(), original_task);
    assert!(task_failure.is_panic());
    let received = task_failure.into_panic();
    let received_identity: *const (dyn Any + Send) = received.as_ref();
    assert!(ptr::eq(
        received_identity.cast::<()>(),
        payload_identity.cast::<()>(),
    ));
    drop(received);
    assert_eq!(retained.strong_count(), 0);
}

#[tokio::test]
async fn startup_failure_retains_cancelled_task_failure_source() {
    let (cancellation, request) = oneshot::channel();
    let task = tokio::spawn(pending::<LocalOutcome<RootProbe, ()>>());
    let original_task = task.id();
    task.abort();
    let failure = startup_failure(task, OwnerCancellationAuthority::new(cancellation), {
        let (publication, receipt) = oneshot::channel();
        drop(publication);
        receipt
    })
    .await;
    let cancellation_request = request.await;
    println!("original cancelled startup task: {original_task:?}");
    assert!(cancellation_request.is_err());
    assert!(StdError::source(&failure).is_some());
    let SpawnError::ActorTaskFailed {
        error: task_failure,
        termination_notification,
        retirement_report,
    } = failure
    else {
        panic!("startup returns its original cancelled executor failure");
    };
    assert_eq!(
        retirement_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound
        )
    );
    assert!(matches!(
        termination_notification,
        Err(RetirementNotificationError::ReceiptClosed { .. })
    ));
    assert_eq!(task_failure.id(), original_task);
    assert!(task_failure.is_cancelled());
}

#[tokio::test]
async fn owned_outcome_classifies_task_panic_and_cancellation_separately() {
    let panicking: JoinHandle<LocalOutcome<RootProbe, ()>> =
        tokio::spawn(async { panic!("the actor task panicked") });
    let panic_task = panicking.id();
    let (cancellation, _request) = oneshot::channel();
    let failure = startup_failure(panicking, OwnerCancellationAuthority::new(cancellation), {
        let (publication, receipt) = oneshot::channel();
        drop(publication);
        receipt
    })
    .await;
    let SpawnError::ActorTaskFailed {
        error: panic_error,
        termination_notification,
        retirement_report,
    } = failure
    else {
        panic!("the original panic remains an owned actor task failure");
    };
    assert_eq!(
        retirement_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound
        )
    );
    assert!(matches!(
        termination_notification,
        Err(RetirementNotificationError::ReceiptClosed { .. })
    ));
    assert_eq!(panic_error.id(), panic_task);
    assert!(panic_error.is_panic());

    let pending_task = tokio::spawn(pending::<LocalOutcome<RootProbe, ()>>());
    let cancellation_task = pending_task.id();
    pending_task.abort();
    let (cancellation, _request) = oneshot::channel();
    let failure = startup_failure(
        pending_task,
        OwnerCancellationAuthority::new(cancellation),
        {
            let (publication, receipt) = oneshot::channel();
            drop(publication);
            receipt
        },
    )
    .await;
    let SpawnError::ActorTaskFailed {
        error: cancelled,
        termination_notification,
        retirement_report,
    } = failure
    else {
        panic!("the original cancellation remains an owned actor task failure");
    };
    assert_eq!(
        retirement_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound
        )
    );
    assert!(matches!(
        termination_notification,
        Err(RetirementNotificationError::ReceiptClosed { .. })
    ));
    assert_eq!(cancelled.id(), cancellation_task);
    assert!(cancelled.is_cancelled());
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "keep the complete outside-fold controller, joined disposal and whole typed original-value oracles together; shortening it would split the single custody law or weaken observations"
)]
async fn owned_outcome_preserves_activation_panic_and_cancellation() {
    let panic_payload: Box<dyn Any + Send> = Box::new(vec![19_u64, 23]);
    let panic_payload_identity: *const (dyn Any + Send) = panic_payload.as_ref();
    let panicking = tokio::spawn(async move {
        resume_unwind(panic_payload);
    });
    let panic_task_id = panicking.id();
    let pending_task = tokio::spawn(async { pending::<()>().await });
    let cancellation_task_id = pending_task.id();
    assert_ne!(panic_task_id, cancellation_task_id);
    let panic_error = panicking
        .await
        .expect_err("the original activation panic remains a native task failure");
    pending_task.abort();
    let cancellation = pending_task
        .await
        .expect_err("the original activation cancellation remains a native task failure");
    assert!(panic_error.is_panic());
    assert!(cancellation.is_cancelled());

    for (failure, task_id) in [
        (panic_error, panic_task_id),
        (cancellation, cancellation_task_id),
    ] {
        let later_task = tokio::spawn(async { pending::<()>().await });
        let later_task_id = later_task.id();
        later_task.abort();
        let later_failure = later_task
            .await
            .expect_err("a coexisting native failure remains independently owned");
        let descendant_values = vec![31_u64, 37];
        let descendant_allocation = descendant_values.as_ptr();
        let outcome: LocalOutcome<RootProbe, Vec<u64>> = ActorExecutionOutcome::Completed {
            behavior: RootProbe {
                terminal_marker: 41,
            },
            completion: Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(
                failure,
            )),
            residual: LocalResidual::Retired {
                interpretation: None,
                source: None,
                settlements: vec![ActionSettlement {
                    creations: Creations::empty(),
                    sends: NoSends,
                    become_: behavior::Step::Continue,
                }],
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
                        control: vec![EventLayer::Owned(ShutdownRequested)],
                        high: Vec::new(),
                        normal: Vec::new(),
                    },
                    activation_tasks: ActivationTasks::new(),
                    descendants: descendant_values,
                    capability_failures: vec![later_failure],
                    terminal_report: Some(Err(Err(Crash::EnvironmentFailed))),
                    retirement_failures: Vec::new(),
                    unread_owner_cancellation: None,
                },
            },
            additional_failures: vec![DriverError::Activation(
                LocalActivationRejection::BindingAbandoned,
            )],
            retirement_panics: Vec::new(),
        };
        let producer = tokio::spawn(async move { outcome });
        let (cancellation, _request) = oneshot::channel();
        let failure = startup_failure(producer, OwnerCancellationAuthority::new(cancellation), {
            let (publication, receipt) = oneshot::channel();
            drop(publication);
            receipt
        })
        .await;
        let SpawnError::Unpublished {
            outcome: returned,
            termination_notification,
            retirement_report,
        } = failure
        else {
            panic!("the complete original local outcome remains owned before publication");
        };
        assert_eq!(
            retirement_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::FailuresFound
            )
        );
        assert!(matches!(
            termination_notification,
            Err(RetirementNotificationError::ReceiptClosed { .. })
        ));
        let ActorExecutionOutcome::Completed {
            behavior,
            completion:
                Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(failure)),
            residual:
                LocalResidual::Retired {
                    interpretation,
                    source,
                    settlements,
                    received_interpretation,
                    received_source,
                    source_index,
                    acquired_ingress,
                    resources:
                        RetirementResources {
                            operation_failures,
                            descendant_report,
                            ingress,
                            activation_tasks,
                            descendants,
                            mut capability_failures,
                            terminal_report,
                            retirement_failures,
                            unread_owner_cancellation,
                        },
                },
            additional_failures,
            retirement_panics,
        } = returned
        else {
            drop(returned);
            panic!(
                "activation failure cannot become ordinary completion or actor-task classification"
            );
        };
        assert_eq!(behavior.terminal_marker, 41);
        assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::NotEstablished,
                ActorFailureAssessment::Incomplete
            )
        );
        assert!(interpretation.is_none());
        assert!(source.is_none());
        let expected_settlements = vec![ActionSettlement {
            creations: Creations::empty(),
            sends: NoSends,
            become_: behavior::Step::Continue,
        }];
        assert_eq!(settlements, expected_settlements);
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(matches!(
            ingress.control.as_slice(),
            [EventLayer::Owned(ShutdownRequested)]
        ));
        assert_eq!(ingress.high, []);
        assert_eq!(ingress.normal, []);
        assert!(activation_tasks.is_empty());
        assert_eq!(descendants.as_slice(), [31, 37]);
        assert_eq!(descendants.as_ptr(), descendant_allocation);
        assert_eq!(terminal_report, Some(Err(Err(Crash::EnvironmentFailed))));
        assert!(retirement_failures.is_empty());
        assert!(unread_owner_cancellation.is_none());
        assert!(matches!(
            additional_failures.as_slice(),
            [DriverError::Activation(
                LocalActivationRejection::BindingAbandoned
            )]
        ));
        assert!(retirement_panics.is_empty());
        assert_eq!(capability_failures.len(), 1);
        let later_failure = capability_failures
            .pop()
            .expect("the whole original later failure remains in its own lane");
        assert_eq!(later_failure.id(), later_task_id);
        assert!(later_failure.is_cancelled());
        assert_eq!(failure.id(), task_id);
        if task_id == panic_task_id {
            assert!(failure.is_panic());
            let payload = failure.into_panic();
            let received_payload_identity: *const (dyn Any + Send) = payload.as_ref();
            assert!(ptr::eq(received_payload_identity, panic_payload_identity));
        } else {
            assert!(failure.is_cancelled());
        }
    }
}

#[tokio::test]
async fn owned_root_task_returns_final_behavior_and_complete_residual() {
    let unpublished = spawn_root_with(
        ActorSpace::new(),
        Config::new(2),
        MailAddr::APPLICATION_ROOT,
        RootProbe { terminal_marker: 0 },
        |_, _, _, _| ObserveInertActions(ignore_root_actions),
    )
    .await;

    let outcome = match unpublished {
        Err(SpawnError::Unpublished {
            outcome,
            termination_notification,
            retirement_report,
        }) => {
            termination_notification.expect("the actual first publication succeeded");
            assert_eq!(
                retirement_report,
                ActorRetirementReport::new(
                    RetirementAssessment::NotEstablished,
                    ActorFailureAssessment::Incomplete
                )
            );
            outcome
        }
        Err(error) => panic!("the committed root was misclassified: {error:?}"),
        Ok(_) => panic!("a stopping root was publicly published"),
    };
    let ActorExecutionOutcome::Completed {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                settlements,
                resources:
                    RetirementResources {
                        operation_failures,
                        descendant_report,
                        terminal_report,
                        retirement_failures,

                        capability_failures,
                        unread_owner_cancellation,
                        ingress,
                        activation_tasks,
                        descendants,
                    },
            },
        completion,
        additional_failures,
        retirement_panics,
    } = outcome
    else {
        panic!("the root task lost its complete terminal outcome")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete
        )
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());

    assert_eq!(behavior.terminal_marker, 19);
    let settlement_status = settlements.settlement_status();
    assert_eq!(settlement_status, SettlementStatus::Accepted);
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, ());
    assert!(matches!(completion, Completion::Stopped));
}

#[tokio::test]
async fn address_reservation_rejection_returns_untouched_initialization() {
    let addresses = ActorSpace::new();
    let reservation = addresses
        .try_reserve(MailAddr::APPLICATION_ROOT)
        .expect("the competing reservation must own the address");
    let rejection = spawn_root_with(
        addresses.clone(),
        Config::new(2),
        MailAddr::APPLICATION_ROOT,
        RootProbe { terminal_marker: 0 },
        |_, _, _, _| {
            ObserveInertActions(|_: &ActionsOf<RootProbe>| {
                panic!("rejected initialization must remain uncommitted")
            })
        },
    )
    .await;

    let Err(SpawnError::HostRejected {
        termination_notification,
        retirement_report,
        additional_failures,
        received_interpretation,
        received_source,
        source_index,
        acquired_ingress,
        terminal_report,
        retirement_failures,
        capability_failures,
        unread_owner_cancellation,
        behavior,
        initialization,
        error: ClaimError::AddressInUse(address),
        control,
        user,
        descendants,
    }) = rejection
    else {
        panic!("reservation refusal must preserve the exact uncommitted root")
    };
    termination_notification.expect("the actual first publication succeeded");
    assert_eq!(
        retirement_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::FailuresFound
        )
    );
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(additional_failures.is_empty());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert_eq!(address, MailAddr::APPLICATION_ROOT);
    assert_eq!(behavior.terminal_marker, 19);
    let InterpretationProgress::Original(initialization) = initialization else {
        panic!("uncommitted initialization must retain its exact original whole Actions");
    };
    assert_eq!(initialization.sends, NoSends);
    assert!(initialization.creates.is_empty());
    assert!(matches!(initialization.become_, behavior::Step::Stop(_)));
    assert_eq!(control.len(), 0);
    assert_eq!(user.len(), 0);
    assert_eq!(descendants, ());
    assert!(addresses.resolve(&MailAddr::APPLICATION_ROOT).is_none());
    drop(reservation);
}

#[tokio::test]
async fn owned_child_task_returns_final_behavior_and_complete_residual() {
    let mut child = spawn_owned_with(
        ActorSpace::new(),
        Config::new(2),
        MailAddr(1),
        RootProbe { terminal_marker: 0 },
        |_, _, _, _| ObserveInertActions(ignore_root_actions),
    )
    .await
    .expect("the child must transfer private commitment before publication");

    child.acknowledge_binding();
    assert!(child.binding.is_none());
    let outcome = child.task.finish().await;
    outcome
        .1
        .expect("the actual first termination publication succeeded");
    let outcome = outcome
        .0
        .expect("the child actor returns its exact outcome");
    let ActorExecutionOutcome::Completed {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                settlements,
                resources:
                    RetirementResources {
                        operation_failures,
                        descendant_report,
                        terminal_report,
                        retirement_failures,

                        capability_failures,
                        unread_owner_cancellation,
                        ingress,
                        activation_tasks,
                        descendants,
                    },
            },
        completion,
        additional_failures,
        retirement_panics,
    } = outcome
    else {
        panic!("the child task lost its complete terminal outcome")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete
        )
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());

    assert_eq!(behavior.terminal_marker, 19);
    let settlement_status = settlements.settlement_status();
    assert_eq!(settlement_status, SettlementStatus::Accepted);
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, ());
    assert!(matches!(completion, Completion::Stopped));
}

#[tokio::test]
async fn interrupted_conflicting_startup_preserves_rejection_and_cleanup_panic() {
    struct CleanupPanic(Vec<u8>);

    impl Drop for CleanupPanic {
        fn drop(&mut self) {
            resume_unwind(Box::new(std::mem::take(&mut self.0)));
        }
    }

    let address = MailAddr(52);
    let addresses = ActorSpace::new();
    let _reservation = addresses.try_reserve(address).expect("occupy the address");
    let original = vec![3_u8, 5, 8];
    let allocation = original.as_ptr();
    let cleanup = CleanupPanic(original);
    let (publisher, termination) = observe::pair();
    let (_owner, cancellation) = oneshot::channel();
    let environment = LocalEnvironment::<RootProbe, _, StandardIngress>::prepare(
        address,
        addresses,
        Config::new(2),
        termination,
        cancellation,
        |_, _, _| ObserveActionsWithRetirement {
            observe: move |_: &ActionsOf<RootProbe>| {
                let _cleanup = &cleanup;
                panic!("conflicting startup must never interpret initialization");
            },
            retirement: (),
        },
    );
    let retirement = Driver::new(RootProbe { terminal_marker: 0 }, environment)
        .run()
        .await
        .unwrap_or_else(|_| panic!("the prepared retirement must complete"));
    assert!(retirement.additional_failures.is_empty());
    assert!(retirement.retirement_panics.is_empty());
    assert!(
        matches!(
            &retirement.residual,
            LocalResidual::Uncommitted {
                startup_rejection: Some(LocalActivationRejection::Address(
                    ClaimError::AddressInUse(rejected)
                )),
                ..
            } if *rejected == address
        ),
        "the completed retirement must own the exact startup rejection"
    );

    let (_report, selected_report) = oneshot::channel();
    let (receipt, notification) = oneshot::channel();
    let (outcome, refused_notification) = LocalRetirement::new(
        TerminationPublication::new(publisher, selected_report),
        receipt,
    )
    .retire(retirement.into());
    assert!(refused_notification.is_none());
    notification
        .await
        .expect("notification received")
        .expect("notification succeeded");
    let ActorExecutionOutcome::ActivationPanicked {
        payload,
        residual:
            LocalResidual::Uncommitted {
                startup_rejection: None,
                ..
            },
        additional_failures,
        retirement_panics,
        ..
    } = outcome
    else {
        panic!("the Driver must retain the original cleanup panic as the activation failure");
    };
    let payload = payload.downcast::<Vec<u8>>().expect("original panic type");
    assert_eq!(*payload, [3, 5, 8]);
    assert_eq!(payload.as_ptr(), allocation);
    assert!(
        matches!(
            additional_failures.as_slice(),
            [DriverError::Activation(LocalActivationRejection::Address(
                ClaimError::AddressInUse(rejected)
            ))] if *rejected == address
        ),
        "the exact startup rejection must survive cleanup exactly once"
    );
    assert!(retirement_panics.is_empty());
}

#[tokio::test]
async fn abandoned_private_binding_returns_untouched_initialization() {
    let addresses = ActorSpace::new();
    let mut child = spawn_owned_with(
        addresses.clone(),
        Config::new(2),
        MailAddr(1),
        RootProbe { terminal_marker: 0 },
        |_, _, _, _| ObserveInertActions(ignore_root_actions),
    )
    .await
    .expect("reservation and private commitment must succeed");

    assert!(addresses.resolve(&MailAddr(1)).is_none());
    let binding = child
        .binding
        .take()
        .expect("private binding awaits its owner");
    drop(binding);
    let outcome = child.task.finish().await;
    outcome
        .1
        .expect("the actual first termination publication succeeded");
    let outcome = outcome
        .0
        .expect("the child actor returns its exact outcome");
    // This exhaustive phase match also checks that active receipts have no slot.
    let ActorExecutionOutcome::ActivationFailed {
        behavior,
        residual:
            LocalResidual::Uncommitted {
                startup_rejection: None,
                initialization,
                resources:
                    RetirementResources {
                        operation_failures,
                        descendant_report,
                        terminal_report,
                        retirement_failures,
                        capability_failures,
                        unread_owner_cancellation,
                        ingress,
                        activation_tasks,
                        descendants,
                    },
            },
        error: LocalActivationRejection::BindingAbandoned,
        additional_failures,
        retirement_panics,
    } = outcome
    else {
        panic!("abandonment must return the exact uncommitted child and actions")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report,
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete
        )
    );
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());

    assert_eq!(behavior.terminal_marker, 19);
    let InterpretationProgress::Original(initialization) = initialization else {
        panic!("uncommitted initialization must retain its exact original whole Actions");
    };
    assert_eq!(initialization.sends, NoSends);
    assert!(initialization.creates.is_empty());
    assert!(matches!(initialization.become_, behavior::Step::Stop(_)));
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(ingress.high.len(), 0);
    assert_eq!(ingress.normal.len(), 0);
    assert!(activation_tasks.is_empty());
    assert_eq!(descendants, ());
    assert!(addresses.resolve(&MailAddr(1)).is_none());
    let termination = child.actor.termination().await;
    assert_eq!(termination, Err(Crash::EnvironmentFailed));
    let replay = child.actor.termination().await;
    assert_eq!(replay, termination);
}
