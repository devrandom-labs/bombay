//! Whitebox tests of terminal outcomes and the retirement report.

use std::panic::panic_any;

use behavior::{ActiveTurn, BehaviorActed, MessageProtocol, Never, NoBirths, NoSends, User};
use behavior_actors::{Crash, Exit, RestartDenial, SupervisionFailureReason};
use bombay_engine::{Completion, DriverError, SettlementFailure};
use communication::Drained;

use super::{
    AbandonedEntry, ActorNotificationReceipts, LocalOutcome, OwnExecution, RetiredActor,
    RetiredFamily, RetirementNotificationError, RetirementPhase, ShutdownReport, ShutdownStanding,
    StoreStanding, UnreadMail,
};
#[cfg(feature = "durable")]
use super::{FollowerEndKind, RetiredFollower};
use crate::ActorExecutionOutcome;
use crate::MailAddr;
use crate::entity::{EntityMetricState, EntityShutdown, FamilyRetirement};
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::local::execution::{ActivationTasks, LocalRetirementRequest};
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
    termination_failed,
};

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
    let joined: Result<LocalOutcome<RetiringActor, ()>, _> = Ok(ActorExecutionOutcome::Completed {
        behavior: RetiringActor,
        completion: Completion::RetirementRequested(LocalRetirementRequest::CapabilityFailed(
            error,
        )),
        additional_failures: Vec::new(),
        retirement_panics: Vec::new(),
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
                    high: Vec::new(),
                    normal: Vec::new(),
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

#[test]
fn own_execution_of_joined_rejects_additional_failures_and_retirement_panics_independently() {
    let clean_residual = || LocalResidual::Retired {
        interpretation: None,
        source: None,
        settlements: Vec::new(),
        received_interpretation: None,
        received_source: None,
        source_index: None,
        acquired_ingress: None,
        resources: RetirementResources {
            operation_failures: ActorFailureAssessment::NoFailuresFound,
            descendant_report: ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            ),
            ingress: Drained {
                control: Vec::new(),
                high: Vec::new(),
                normal: Vec::new(),
            },
            activation_tasks: ActivationTasks::new(),
            descendants: (),
            capability_failures: Vec::new(),
            terminal_report: None,
            retirement_failures: Vec::new(),
            unread_owner_cancellation: None,
        },
    };

    let clean: Result<LocalOutcome<RetiringActor, ()>, _> = Ok(ActorExecutionOutcome::Completed {
        behavior: RetiringActor,
        completion: Completion::Stopped,
        additional_failures: Vec::new(),
        retirement_panics: Vec::new(),
        residual: clean_residual(),
    });
    assert_eq!(OwnExecution::of_joined(&clean), OwnExecution::Orderly);

    let with_additional: Result<LocalOutcome<RetiringActor, ()>, _> =
        Ok(ActorExecutionOutcome::Completed {
            behavior: RetiringActor,
            completion: Completion::Stopped,
            additional_failures: vec![DriverError::Settlement(SettlementFailure::Rejected)],
            retirement_panics: Vec::new(),
            residual: clean_residual(),
        });
    assert_eq!(
        OwnExecution::of_joined(&with_additional),
        OwnExecution::Faulted
    );
    assert_eq!(
        ActorRetirementReport::from_joined(&with_additional, &Ok(())).failures(),
        ActorFailureAssessment::FailuresFound
    );

    let with_retirement_panic: Result<LocalOutcome<RetiringActor, ()>, _> =
        Ok(ActorExecutionOutcome::Completed {
            behavior: RetiringActor,
            completion: Completion::Stopped,
            additional_failures: Vec::new(),
            retirement_panics: vec![Box::new("retirement panic")],
            residual: clean_residual(),
        });
    assert_eq!(
        OwnExecution::of_joined(&with_retirement_panic),
        OwnExecution::Faulted
    );
    assert_eq!(
        ActorRetirementReport::from_joined(&with_retirement_panic, &Ok(())).failures(),
        ActorFailureAssessment::FailuresFound
    );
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
        OwnExecution::Orderly,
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
    actors = report.joined.actors;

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
    actors = report.joined.actors;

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

const RECEIVED: ActorNotificationReceipts = ActorNotificationReceipts {
    termination: Ok(()),
    retirement: Ok(()),
};

/// A row whose actor ended as `own`, with `retirement` and both notifications published.
fn row(own: OwnExecution, retirement: ActorRetirementReport) -> RetiredActor {
    RetiredActor::new(
        "actor",
        MailAddr(7),
        retirement,
        RECEIVED,
        UnreadMail::lost(),
        None,
        own,
    )
}

const fn assessed(
    retirement: RetirementAssessment,
    failures: ActorFailureAssessment,
) -> ActorRetirementReport {
    ActorRetirementReport::new(retirement, failures)
}

#[test]
fn an_actor_row_contains_only_the_failures_below_an_orderly_owner() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;

    let clean = row(OwnExecution::Orderly, assessed(established, none));
    assert_eq!(clean.standing(), ShutdownStanding::Clean);
    let contained = row(OwnExecution::Orderly, assessed(established, found));
    assert_eq!(
        contained.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );

    let ended_alone = row(OwnExecution::EndedUnasked, assessed(established, none));
    assert_eq!(ended_alone.standing(), ShutdownStanding::Clean);
    let gave_up = row(OwnExecution::EndedUnasked, assessed(established, found));
    assert_eq!(gave_up.standing(), ShutdownStanding::Unclean);

    let own_fault = row(OwnExecution::Faulted, assessed(established, found));
    assert_eq!(own_fault.standing(), ShutdownStanding::Unclean);
    let own_fault_alone = row(OwnExecution::Faulted, assessed(established, none));
    assert_eq!(own_fault_alone.standing(), ShutdownStanding::Unclean);
    let unestablished = row(
        OwnExecution::Orderly,
        assessed(RetirementAssessment::NotEstablished, found),
    );
    assert_eq!(unestablished.standing(), ShutdownStanding::Unclean);
    let unchecked = row(
        OwnExecution::Orderly,
        assessed(established, ActorFailureAssessment::Incomplete),
    );
    assert_eq!(unchecked.standing(), ShutdownStanding::Unclean);
    let unpublished = RetiredActor::new(
        "actor",
        MailAddr(7),
        assessed(established, found),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Err(RetirementNotificationError::Panicked {
                payload: Box::new(()),
            }),
        },
        UnreadMail::lost(),
        None,
        OwnExecution::Orderly,
    );
    assert_eq!(unpublished.standing(), ShutdownStanding::Unclean);
}

#[test]
fn an_unrecovered_failure_below_an_orderly_owner_is_unclean() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;

    // The same failure, once contained by a restart and once left unrecovered.
    let contained = assessed(established, none).with_failures(found);
    let unrecovered = assessed(established, none).with_unrecovered_failures(found);
    assert_eq!(
        row(OwnExecution::Orderly, contained).standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
    assert_eq!(
        row(OwnExecution::Orderly, unrecovered).standing(),
        ShutdownStanding::Unclean
    );
    assert_eq!(
        row(OwnExecution::EndedUnasked, unrecovered).standing(),
        ShutdownStanding::Unclean
    );

    // Unrecovered failures that were not fully checked are not known to be absent.
    let unchecked =
        assessed(established, none).with_unrecovered_failures(ActorFailureAssessment::Incomplete);
    assert_eq!(
        row(OwnExecution::Orderly, unchecked).standing(),
        ShutdownStanding::Unclean
    );

    assert_eq!(
        ShutdownReport::new(vec![row(OwnExecution::Orderly, contained)]).standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
    assert_eq!(
        ShutdownReport::new(vec![
            row(OwnExecution::Orderly, contained),
            row(OwnExecution::Orderly, unrecovered),
        ])
        .standing(),
        ShutdownStanding::Unclean
    );
}

#[test]
fn a_report_keeps_unrecovered_failures_apart_from_contained_ones() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;
    let clean = assessed(established, none);
    assert_eq!(clean.unrecovered_failures(), none);

    let contained = clean.with_failures(found);
    assert_eq!(contained.retirement(), established);
    assert_eq!(contained.failures(), found);
    assert_eq!(contained.unrecovered_failures(), none);
    assert_eq!(contained, assessed(established, found));

    let unrecovered = clean.with_unrecovered_failures(found);
    assert_eq!(unrecovered.retirement(), established);
    assert_eq!(unrecovered.failures(), found);
    assert_eq!(unrecovered.unrecovered_failures(), found);
    assert_eq!(unrecovered, contained);
    assert_ne!(unrecovered, clean);
    assert_ne!(
        unrecovered.unrecovered_failures(),
        contained.unrecovered_failures()
    );
}

#[test]
fn incomplete_unrecovered_failures_promote_to_found() {
    let none = ActorFailureAssessment::NoFailuresFound;
    let clean = assessed(RetirementAssessment::Established, none);
    let incomplete = ActorFailureAssessment::Incomplete;
    let found = ActorFailureAssessment::FailuresFound;
    let contained = clean.with_failures(found);
    let unrecovered = clean.with_unrecovered_failures(found);
    assert_eq!(
        clean.with_unrecovered_failures(none).unrecovered_failures(),
        none
    );
    assert_eq!(
        contained
            .with_unrecovered_failures(none)
            .unrecovered_failures(),
        none
    );
    assert_eq!(
        unrecovered.with_failures(found).unrecovered_failures(),
        found
    );
    assert_eq!(
        unrecovered.with_failures(none).unrecovered_failures(),
        found
    );
    let unchecked = clean.with_unrecovered_failures(incomplete);
    assert_eq!(unchecked.failures(), incomplete);
    assert_eq!(unchecked.unrecovered_failures(), incomplete);
    assert_eq!(
        unchecked
            .with_unrecovered_failures(found)
            .unrecovered_failures(),
        found
    );
}

#[test]
fn combining_reports_preserves_unrecovered_failures() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;
    let clean = assessed(established, none);
    let contained = clean.with_failures(found);
    let unrecovered = clean.with_unrecovered_failures(found);

    // An unrecovered failure on either side of a combination stays unrecovered.
    assert_eq!(clean.combine(unrecovered).unrecovered_failures(), found);
    assert_eq!(unrecovered.combine(clean).unrecovered_failures(), found);
    assert_eq!(contained.combine(unrecovered).unrecovered_failures(), found);
    assert_eq!(contained.combine(clean).unrecovered_failures(), none);
    assert_eq!(contained.combine(contained).unrecovered_failures(), none);
    let unestablished = assessed(RetirementAssessment::NotEstablished, none);
    assert_ne!(clean, unestablished);
    let both = unrecovered.combine(unestablished);
    assert_eq!(both.retirement(), RetirementAssessment::NotEstablished);
    assert_eq!(both.failures(), found);
    assert_eq!(both.unrecovered_failures(), found);
    assert_eq!(
        unestablished.combine(contained).unrecovered_failures(),
        none
    );
}

#[test]
fn only_a_normal_collected_or_cancelled_termination_did_not_fail() {
    let ended_in_order: [Termination<MailAddr>; 3] =
        [Ok(Exit::Normal), Ok(Exit::Collected), Err(Crash::Cancelled)];
    for termination in ended_in_order {
        assert!(
            !termination_failed(&termination),
            "{termination:?} is no failure"
        );
    }

    let failed: [Termination<MailAddr>; 7] = [
        Ok(Exit::LinkDied(MailAddr(7))),
        Ok(Exit::SupervisionFailed(
            SupervisionFailureReason::StableChildStopped,
        )),
        Ok(Exit::SupervisionFailed(
            SupervisionFailureReason::RestartDenied(RestartDenial::AttemptSequenceExhausted),
        )),
        Err(Crash::Failed),
        Err(Crash::EnvironmentFailed),
        Err(Crash::CapabilityFailed),
        Err(Crash::Panicked),
    ];
    for termination in failed {
        assert!(
            termination_failed(&termination),
            "{termination:?} is a failure"
        );
    }
}

#[tokio::test]
async fn a_lost_join_makes_an_orderly_row_unclean() {
    let task = tokio::spawn(async { panic_any(Box::new(197_u64)) });
    let error = task.await.expect_err("the disposal task panics");
    let unjoined = RetiredActor::new(
        "actor",
        MailAddr(7),
        assessed(
            RetirementAssessment::Established,
            ActorFailureAssessment::FailuresFound,
        ),
        RECEIVED,
        UnreadMail::lost(),
        Some(error),
        OwnExecution::Orderly,
    );
    assert_eq!(unjoined.standing(), ShutdownStanding::Unclean);
}

#[test]
fn a_report_stands_as_its_worst_row_and_its_own_custody() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;
    let clean = || row(OwnExecution::Orderly, assessed(established, none));
    let contained = || row(OwnExecution::Orderly, assessed(established, found));
    let faulted = || row(OwnExecution::Faulted, assessed(established, found));

    assert_eq!(
        ShutdownReport::default().standing(),
        ShutdownStanding::Clean
    );
    assert_eq!(
        ShutdownReport::new(vec![clean(), clean()]).standing(),
        ShutdownStanding::Clean
    );
    assert_eq!(
        ShutdownReport::new(vec![clean(), contained()]).standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
    assert_eq!(
        ShutdownReport::new(vec![contained(), faulted(), clean()]).standing(),
        ShutdownStanding::Unclean
    );

    let abandoned =
        ShutdownReport::new(vec![contained()]).with_abandoned(vec![AbandonedEntry::new(
            "ledger",
            RetirementPhase::StateTables,
            3,
        )]);
    assert_eq!(abandoned.standing(), ShutdownStanding::Unclean);
    let custodian = ShutdownReport::new(vec![contained()]).with_internal_failures(found);
    assert_eq!(custodian.standing(), ShutdownStanding::Unclean);
    let sound = ShutdownReport::new(vec![contained()]).with_store(StoreStanding::Sound);
    assert_eq!(
        sound.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[cfg(feature = "durable")]
#[test]
fn a_faulted_store_or_follower_makes_the_report_unclean() {
    let established = RetirementAssessment::Established;
    let found = ActorFailureAssessment::FailuresFound;
    let none = ActorFailureAssessment::NoFailuresFound;
    let contained = || row(OwnExecution::Orderly, assessed(established, found));

    let faulted_store = ShutdownReport::new(vec![contained()]).with_store(StoreStanding::Faulted);
    assert_eq!(faulted_store.standing(), ShutdownStanding::Unclean);

    let stopped = RetiredFollower::new(
        "ledger",
        Some(FollowerEndKind::StopRequested),
        assessed(established, none),
    );
    assert_eq!(stopped.standing(), ShutdownStanding::Clean);
    let failed = RetiredFollower::new(
        "ledger",
        Some(FollowerEndKind::StoreFault),
        assessed(established, found),
    );
    assert_eq!(failed.standing(), ShutdownStanding::Unclean);
    assert_eq!(
        ShutdownReport::new(vec![contained()])
            .with_followers(vec![stopped])
            .standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
    assert_eq!(
        ShutdownReport::new(vec![contained()])
            .with_followers(vec![stopped, failed])
            .standing(),
        ShutdownStanding::Unclean
    );
}

#[test]
fn a_family_stands_clean_only_when_it_settled() {
    let abandoned = RetiredFamily::new::<RetiringActor, u64>(
        "ledger",
        FamilyRetirement::new(
            EntityShutdown::Abandoned { aborted: 2 },
            EntityMetricState::default().snapshot(),
            None,
        ),
    );
    assert_eq!(abandoned.standing(), ShutdownStanding::Unclean);
    let report = ShutdownReport::default().with_families(vec![abandoned]);
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
}

#[test]
fn an_abandoned_entry_leaves_shutdown_unestablished_without_losing_its_name() {
    let entry = AbandonedEntry::new("ledger", RetirementPhase::StateTables, 3);
    let report = ShutdownReport::default().with_abandoned(vec![entry]);

    assert_eq!(report.abandoned(), [entry]);
    assert_eq!(
        report.assessment(),
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete,
        )
    );
}

#[test]
fn an_abandoned_family_reports_how_many_tasks_it_aborted() {
    let family = RetiredFamily::new::<RetiringActor, u64>(
        "ledger",
        FamilyRetirement::new(
            EntityShutdown::Abandoned { aborted: 2 },
            EntityMetricState::default().snapshot(),
            None,
        ),
    );

    assert_eq!(family.abandoned_tasks(), Some(2));
    assert_eq!(
        family.retirement(),
        ActorRetirementReport::new(
            RetirementAssessment::NotEstablished,
            ActorFailureAssessment::Incomplete,
        )
    );
}
