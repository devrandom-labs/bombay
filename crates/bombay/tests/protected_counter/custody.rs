use bombay::prelude::MailAddr;
use bombay::{ActorFailureAssessment, RetirementAssessment, ShutdownReport};

// The joined shutdown report's own row for one actor, not a reduced shadow outcome.
pub(super) fn completed_actor(report: &ShutdownReport, address: MailAddr) {
    let mut rows = report
        .actors()
        .iter()
        .filter(|actor| actor.address() == address);
    let (Some(actor), None) = (rows.next(), rows.next()) else {
        panic!("actual native actor has exactly one joined retirement row");
    };
    let retirement = actor.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(
        retirement.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    let notifications = actor.notifications();
    assert!(notifications.termination.is_ok());
    assert!(notifications.retirement.is_ok());
}
