use super::{ApplicationScope, ExternalActorError, MailboxCapacity};
use crate::actors::ActorExt;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::remote::{ExportClientError, ExportError};
use crate::{
    ActorFailureAssessment, ApplicationParts, CompletedWork, Completion, RetirementAssessment,
    ShutdownLedger,
};
use behavior::{AllocationRejection, BehaviorBase, MessageProtocol};
use bombay::RootRetirement;
use std::error::Error as StdError;
use std::ptr;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one exhausted namespace distinguishes both owning errors and the successful client"
)]
async fn export_client_refusals_keep_originals_and_native_allocation_cause() {
    let scope = ApplicationScope {
        allocations: ApplicationAddresses::from_next(u64::MAX - 2),
        client_capacity: MailboxCapacity::default(),
        mailbox_capacity: MailboxCapacity::default(),
    };
    let external = scope.external::<MessageProtocol<MailAddr, u64>>().unwrap();
    let external_recipient = external.recipient();
    let expected_external = external_recipient.clone();
    let ApplicationParts {
        disposition: outcome,
        root_report: _root_report,
        root: native,
        notifications,
        families: (),
    } = scope
        .with_root(
            ShutdownLedger {
                entries: vec![13, 17],
                received: Vec::new(),
            }
            .stop_on_shutdown(),
        )
        .run_with(move |application| async move {
            let root = application.root().established_recipient();
            let expected_root = root.clone();
            let unowned =
                application.export_client::<_, MessageProtocol<MailAddr, u64>>(external_recipient);
            let available =
                application.export_client::<_, MessageProtocol<MailAddr, u64>>(root.clone());
            let construction = application.export_client::<_, MessageProtocol<MailAddr, u64>>(root);
            let shutdown = application.shutdown();
            let report = application.lifecycle().retirement().await;
            (
                unowned,
                available,
                construction,
                expected_root,
                shutdown,
                report,
                external,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Application starts"))
        .into_parts();
    let CompletedWork {
        output: originals,
        cleanup,
    } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the original Work results are retained"));
    let RootRetirement { retirement, .. } = native.expect("the original root joins");
    let notifications = notifications.expect("both notification results are acquired");
    let (unowned, available, construction, expected_root, shutdown, report, external) = originals;
    assert!(cleanup.is_ok());
    assert!(notifications.termination.is_ok());
    assert!(notifications.retirement.is_ok());
    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
    let custody = retirement
        .custody()
        .expect("the native root state survives");
    assert_eq!(custody.behavior.base().entries, [13, 17]);
    assert_eq!(custody.behavior.base().received, []);
    assert_eq!(custody.descendants, []);
    assert_eq!(custody.child_failures, []);
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert!(shutdown.is_ok());
    assert!(matches!(
        &unowned,
        Err(ExportClientError { target, cause: ExportError::UnownedTarget }) if target == &expected_external
    ));
    assert!(
        available.is_ok(),
        "the refusal preserves the last available reply endpoint"
    );
    let ExportClientError {
        target: returned_root,
        cause: error,
    } = construction
        .as_ref()
        .err()
        .expect("the owned root retains its native reply-allocation refusal");
    let ExportError::Endpoint { cause } = error else {
        panic!("native reply allocation retains its exact endpoint cause");
    };
    let ExternalActorError::Allocation(rejection) = cause;
    let source = StdError::source(error).expect("the actual native cause is chained");
    let retained_address = ptr::from_ref(source).addr();
    let original_address = ptr::from_ref(cause).addr();
    let allocation = StdError::source(cause).expect("the actual allocation cause is retained");
    assert_eq!(returned_root, &expected_root);
    assert_eq!(*rejection, AllocationRejection::Exhausted);
    assert_eq!(retained_address, original_address);
    assert_eq!(allocation.to_string(), rejection.to_string());
    drop((
        unowned,
        available,
        construction,
        external,
        expected_external,
        expected_root,
    ));
}
