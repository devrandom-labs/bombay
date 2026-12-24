//! Correlated application calls refuse address exhaustion before invoking the builder.

use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ActorInterface, ExternalActor, ExternalActorError, call_target};
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::{ApplicationCallRefusal, CallError, Reply, correlate};
use behavior::{AllocationRejection, MessageProtocol};
use communication::TrySendError;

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

/// Runs in every feature set: a non-waiting attempt needs no `remote` transport.
#[tokio::test(flavor = "current_thread")]
async fn an_application_client_attempt_returns_the_exact_command_when_full_or_closed() {
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        MailboxCapacity::new(1).expect("one slot is a valid capacity"),
    );
    let mut target = interface
        .external::<MessageProtocol<MailAddr, Vec<u64>>>()
        .expect("the target is established");
    let client = interface
        .client_to::<_, MessageProtocol<MailAddr, u64>>(target.recipient())
        .expect("the client is established");
    // One requested slot rounds up to the runtime minimum of two.
    for value in 0..2 {
        assert!(client.try_send(vec![value]).is_ok());
    }
    let command = vec![43, 47];
    let allocation = command.as_ptr();
    let Err(TrySendError::Full(command)) = client.try_send(command) else {
        panic!("a full target refuses at once");
    };
    assert_eq!(command.as_ptr(), allocation);

    target.close_admission();
    let Err(TrySendError::Closed(command)) = client.try_send(command) else {
        panic!("a closed target refuses at once");
    };
    assert_eq!(command, [43, 47]);
    assert_eq!(command.as_ptr(), allocation);
    for value in 0..2 {
        let admitted = target.receive().await.expect("the accepted prefix remains");
        assert_eq!(admitted.from, client.address());
        assert_eq!(admitted.message, [value]);
    }
}
