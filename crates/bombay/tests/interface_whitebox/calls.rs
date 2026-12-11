//! Correlated application calls refuse address exhaustion before invoking the builder.

use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ExternalActor, ExternalActorError, call_target};
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::{ApplicationCallRefusal, CallError, Reply, correlate};
use behavior::{AllocationRejection, MessageProtocol};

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
    let target = ExternalActor::<MessageProtocol<MailAddr, Vec<u64>>>::establish(
        &ApplicationAddresses::new(),
        MailboxCapacity::default(),
    )
    .expect("the exact call target is established");
    let recipient = target.recipient();
    let command = vec![43, 47];
    let allocation = command.as_ptr();
    let refused = call_target(
        &ApplicationAddresses::from_next(u64::MAX),
        &recipient,
        move |reply: Reply<u64>| {
            drop(reply);
            command
        },
    )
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
}
