mod application_support;
use application_support::{retired_clean, within};
use bombay::TrySendError;
use bombay::behavior::{EstablishedDelivery, MessageProtocol};
use bombay::prelude::*;
use core::{
    future::Future,
    pin::pin,
    ptr,
    task::{Context, Poll},
};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};

struct AdmissionWakeCause {
    retained: Arc<()>,
}

struct AdmissionWake {
    original: Mutex<Option<Box<AdmissionWakeCause>>>,
}

impl Wake for AdmissionWake {
    fn wake(self: Arc<Self>) {
        let original = self
            .original
            .lock()
            .expect("the notification cause remains exclusively owned")
            .take()
            .expect("the first notification transfers its original cause");
        resume_unwind(original);
    }
}

type Payloads = MessageProtocol<MailAddr, Box<[u8]>>;
type Replies = MessageProtocol<MailAddr, Read>;

/// The counter's answer and the origin it observed on the command.
#[derive(Debug, PartialEq, Eq)]
struct Read {
    value: u64,
    reader: MailAddr,
}

enum CounterCommand {
    Read(EstablishedRecipient<Replies>),
}

struct Counter;

#[bombay::actor(sends = pub(crate) { replies: Vec<EstablishedDelivery<Replies>>, })]
#[allow(
    clippy::unnecessary_wraps,
    clippy::unused_self,
    reason = "the pure owning Behavior contract returns typed Actions"
)]
impl Counter {
    fn receive(&mut self, from: MailAddr, command: CounterCommand) -> BehaviorActed<Self> {
        let CounterCommand::Read(reply_to) = command;
        Ok(Actions::cont().send_replies(EstablishedDelivery::new(
            reply_to,
            Read {
                value: 42,
                reader: from,
            },
        )))
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one temporal witness conserves the original notification, queued input and independent actor progress"
)]
async fn notification_unwind_preserves_the_admitted_original_and_independent_actor_progress() {
    let original_cause = Box::new(AdmissionWakeCause {
        retained: Arc::new(()),
    });
    let cause_allocation = ptr::from_ref(original_cause.as_ref()).cast::<()>();
    let cause_custody = Arc::downgrade(&original_cause.retained);
    let notification = Arc::new(AdmissionWake {
        original: Mutex::new(Some(original_cause)),
    });
    let original_message = vec![17, 23].into_boxed_slice();
    let message_allocation = original_message.as_ptr();

    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(Counter.stop_on_shutdown())
        .await
        .expect("the independent counter launches");
    let mut source = app.external::<Replies>().expect("the real source actor");
    let mut recipient = app
        .external::<Payloads>()
        .expect("the real exact recipient actor");
    let source_address = source.address();
    let root_address = root.address();
    let target = recipient.recipient();
    let (original_cause, acquired) = {
        let waker = Waker::from(notification);
        let mut context = Context::from_waker(&waker);
        let mut receive = pin!(recipient.receive());
        let parked = receive.as_mut().poll(&mut context);
        assert!(parked.is_pending(), "the actual empty user lane is parked");

        let attempted = catch_unwind(AssertUnwindSafe(|| {
            source.try_send(&target, original_message)
        }));
        let original_cause = match attempted {
            Err(original) => original,
            Ok(Ok(())) => {
                panic!("the registered real consumer notification must unwind")
            }
            Ok(Err(TrySendError::Full(_))) => {
                panic!("the empty exact mailbox has capacity")
            }
            Ok(Err(TrySendError::Closed(_))) => {
                panic!("the exact recipient remains live")
            }
        };
        assert_eq!(
            ptr::from_ref(original_cause.as_ref()).cast::<()>(),
            cause_allocation
        );
        let mut context = Context::from_waker(Waker::noop());
        let acquired = receive.as_mut().poll(&mut context);
        (original_cause, acquired)
    };
    recipient.close_admission();
    let exhausted = recipient.receive().await;
    assert!(
        exhausted.is_none(),
        "there is exactly one admitted original"
    );

    let admitted = source.try_send(
        &root.established_recipient(),
        CounterCommand::Read(source.recipient()),
    );
    match admitted {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => panic!("the independent root has capacity"),
        Err(TrySendError::Closed(_)) => panic!("the independent root remains live"),
    }
    let reply = within(source.receive())
        .await
        .expect("the root's actual Actions reply");
    assert_eq!(reply.from, root_address);
    assert_eq!(
        reply.message,
        Read {
            value: 42,
            reader: source_address,
        }
    );
    source.close_admission();
    let exhausted = source.receive().await;
    assert!(
        exhausted.is_none(),
        "the root emits exactly its one useful reply"
    );

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), root_address);

    assert_eq!(
        ptr::from_ref(original_cause.as_ref()).cast::<()>(),
        cause_allocation
    );
    assert_eq!(cause_custody.strong_count(), 1);
    let original_message = match acquired {
        Poll::Ready(Some(original)) => original,
        Poll::Ready(None) => panic!("wake unwind does not close admission"),
        Poll::Pending => {
            panic!("publication precedes notification unwind: the original is queued")
        }
    };
    assert_eq!(original_message.from, source_address);
    assert_eq!(original_message.message.as_ptr(), message_allocation);
    assert_eq!(original_message.message.as_ref(), &[17, 23]);
    drop(original_cause);
    assert_eq!(cause_custody.strong_count(), 0);
}
