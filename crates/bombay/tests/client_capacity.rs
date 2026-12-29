//! Every reply endpoint an application establishes shares its configured limit.

mod application_support;

use application_support::{retired_clean, within};
use bombay::actors::ActorExt;
use bombay::behavior::{MessageProtocol, Never};
use bombay::{App, MailAddr, MailboxCapacity};
use communication::TrySendError;
use std::ptr;

struct Root;

#[bombay::actor(message = Never)]
impl Root {}

type Replies = MessageProtocol<MailAddr, Box<[u8]>>;

#[tokio::test(flavor = "current_thread")]
async fn early_and_late_endpoints_share_the_configured_limit_and_keep_rejected_values() {
    let capacity = MailboxCapacity::new(3).expect("a positive minimum rounds to four");
    assert_eq!(capacity.get(), 4);
    let application = within(App::begin().mailbox_capacity(capacity).open())
        .await
        .expect("the application starts");
    let mut application = within(application.ready())
        .await
        .expect("the application starts");
    let mut early = application
        .external::<Replies>()
        .expect("the early endpoint starts");
    let early_origin = early.address();
    let early_recipient = early.recipient();
    for value in 0..4 {
        let admitted = early.try_send(&early_recipient, vec![value].into_boxed_slice());
        assert!(admitted.is_ok());
    }
    let rejected = vec![41].into_boxed_slice();
    let identity = rejected.as_ptr();
    let Err(TrySendError::Full(original)) = early.try_send(&early_recipient, rejected) else {
        panic!("the fifth exact input must be returned on saturation");
    };
    assert!(ptr::eq(identity, original.as_ptr()));

    let root = within(application.launch(Root.stop_on_shutdown()))
        .await
        .expect("the root launches");
    let mut late = application
        .external::<Replies>()
        .expect("the late endpoint starts");
    assert_ne!(late.address(), early_origin);
    let late_recipient = late.recipient();
    for value in 0..4 {
        let admitted = late.try_send(&late_recipient, vec![value + 10].into_boxed_slice());
        assert!(admitted.is_ok());
    }
    let rejection = late.try_send(&late_recipient, original);
    let Err(TrySendError::Full(original)) = rejection else {
        panic!("the later endpoint must inherit the same bound");
    };
    assert!(ptr::eq(identity, original.as_ptr()));

    // Each accepted prefix outlives the application that established it.
    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), root.address());
    early.close_admission();
    late.close_admission();
    for value in 0..4 {
        let accepted = early
            .receive()
            .await
            .expect("the early accepted prefix remains");
        assert_eq!(accepted.from, early_origin);
        assert_eq!(&*accepted.message, &[value]);
        let accepted = late
            .receive()
            .await
            .expect("the late accepted prefix remains");
        assert_eq!(accepted.from, late.address());
        assert_eq!(&*accepted.message, &[value + 10]);
    }
    assert!(early.receive().await.is_none());
    assert!(late.receive().await.is_none());
    assert!(ptr::eq(identity, original.as_ptr()));
}

#[test]
fn invalid_client_limits_return_the_original_requested_minimum() {
    let zero = MailboxCapacity::new(0).expect_err("empty requested capacity is invalid");
    assert_eq!(zero.minimum, 0);
    let overflow =
        MailboxCapacity::new(usize::MAX).expect_err("rounding must be checked before allocation");
    assert_eq!(overflow.minimum, usize::MAX);
    assert_eq!(
        MailboxCapacity::new(1)
            .expect("the primitive floor is two")
            .get(),
        2
    );
}

#[test]
fn unsupported_mailbox_minimums_return_the_original_request() {
    for minimum in [
        (1_usize << 30) + 1,
        (1_usize << 31) - 1,
        1_usize << 31,
        (1_usize << 31) + 1,
        usize::MAX - 1,
        usize::MAX,
        0,
    ] {
        let rejection = MailboxCapacity::new(minimum)
            .expect_err("an unsupported minimum is refused before mailbox construction");
        assert_eq!(rejection.minimum, minimum);
    }
}

#[test]
fn supported_mailbox_minimums_preserve_the_rounded_capacity() {
    for (minimum, effective) in [
        (1, 2),
        (2, 2),
        (3, 4),
        (1_023, 1_024),
        (1_024, 1_024),
        ((1_usize << 29) + 1, 1_usize << 30),
        ((1_usize << 30) - 1, 1_usize << 30),
        (1_usize << 30, 1_usize << 30),
    ] {
        let capacity = MailboxCapacity::new(minimum)
            .expect("the native capacity range includes this rounded minimum");
        assert_eq!(capacity.get(), effective);
    }
}
