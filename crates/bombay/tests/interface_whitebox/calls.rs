//! Correlated application calls refuse address exhaustion before invoking the builder.

use crate::actors::ActorExt;
use crate::address::ApplicationAddresses;
use crate::application::{Application, ApplicationParts, CompletedWork, ExternalActorError};
use crate::local::reply::{ApplicationCallRefusal, CallError, Reply, correlate};
use crate::{Completion, RootRetirement, ShutdownLedger};
use behavior::{AllocationRejection, BehaviorBase};

fn assert_uninvoked_builder<Build>(build: Build, allocation: *const u64)
where
    Build: FnOnce(Reply<u64>) -> Vec<u64>,
{
    let (reply, _awaited) = correlate::<u64>();
    let command = build(reply);
    assert_eq!(command, [43, 47]);
    assert_eq!(command.as_ptr(), allocation);
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_allocation_returns_the_uninvoked_builder() {
    let ApplicationParts {
        disposition,
        root_report: _root_report,
        root,
        notifications: _notifications,
        families: (),
    } = Application::new(
        ShutdownLedger {
            entries: vec![41],
            received: Vec::new(),
        }
        .stop_on_shutdown(),
    )
    .run_with(|mut application| async move {
        application.allocations = ApplicationAddresses::from_next(u64::MAX);
        let command = vec![43, 47];
        let allocation = command.as_ptr();
        let refused = application
            .call(move |reply: Reply<u64>| {
                drop(reply);
                command
            })
            .await;
        let Err(CallError::Refused(ApplicationCallRefusal::Allocation { build, cause })) = refused
        else {
            panic!("an exhausted allocator refuses the root call");
        };
        assert!(matches!(
            cause,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        assert_uninvoked_builder(build, allocation);

        let command = vec![43, 47];
        let allocation = command.as_ptr();
        let target = application.root().established_recipient();
        let refused = application
            .call_to(&target, move |reply: Reply<u64>| {
                drop(reply);
                command
            })
            .await;
        let Err(CallError::Refused(ApplicationCallRefusal::Allocation { build, cause })) = refused
        else {
            panic!("an exhausted allocator refuses the exact-target call");
        };
        assert!(matches!(
            cause,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        assert_uninvoked_builder(build, allocation);
        application.shutdown().expect("shutdown admitted");
    })
    .await
    .unwrap_or_else(|_| panic!("the actual caller host is entered"))
    .into_parts();
    let CompletedWork {
        output: (),
        cleanup,
    } = disposition
        .try_into_completed()
        .unwrap_or_else(|_| panic!("work completed"));
    cleanup.expect("the actual cleanup producer completed independently");
    let RootRetirement { retirement, .. } =
        root.expect("the original root retirement remains available");
    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
    let custody = retirement
        .custody()
        .expect("the root retains its original data");
    assert_eq!(custody.behavior.base().received, []);
}
