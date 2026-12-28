//! Whitebox tests of terminal outcomes and the retirement report.

use std::panic::panic_any;

use behavior::{ActiveTurn, BehaviorActed, MessageProtocol, Never, NoBirths, NoSends, User};
use bombay_engine::Completion;
use communication::Drained;

use super::{
    AbandonedEntry, ActorNotificationReceipts, LocalOutcome, RetiredActor, RetiredFamily,
    RetirementNotificationError, RetirementPhase, ShutdownReport, UnreadMail,
};
use crate::ActorExecutionOutcome;
use crate::MailAddr;
use crate::entity::{EntityMetricState, EntityShutdown, FamilyRetirement};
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
