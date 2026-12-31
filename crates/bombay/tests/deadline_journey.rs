mod application_support;

use application_support::{retired_clean, within};
use bombay::App;
use bombay::behavior::{BehaviorBase, MessageProtocol, Step};
use bombay::prelude::*;
use std::time::{Duration, Instant};

struct Booking {
    recipient: EstablishedRecipient<MessageProtocol<MailAddr, u32>>,
    version: u32,
}

#[bombay::actor(message = Never, sends = pub(crate) {
    notices: Vec<EstablishedDelivery<MessageProtocol<MailAddr, u32>>>
})]
impl Booking {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the actor initializer uses the owning controlled-error Behavior result"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(EstablishedDelivery::new(
            self.recipient.clone(),
            self.version,
        )))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn deadline_and_inactivity_keep_their_order_and_complete_retirement() {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let mut observer = app
        .external::<MessageProtocol<MailAddr, u32>>()
        .expect("the booking notice recipient is established before construction");
    let booking = Booking {
        recipient: observer.recipient(),
        version: 1,
    }
    .with_deadline(Some(Instant::now()), |booking| {
        booking.version += 10;
        Step::Continue
    })
    .with_receive_timeout(Duration::ZERO, |booking| {
        Actions::stop().with_send(EstablishedDelivery::new(
            booking.base().recipient.clone(),
            booking.base().version,
        ))
    })
    .stop_on_shutdown();
    let root = app
        .launch(booking)
        .await
        .expect("the booking starts on the running application");
    let termination = within(root.termination()).await;
    assert_eq!(termination, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    let [booking] = report.actors() else {
        panic!("the launched booking is the application's only actor");
    };
    assert_eq!(booking.address(), root.address());
    observer.close_admission();
    let first = observer
        .receive()
        .await
        .expect("the accepted initialization notice is independently received");
    let second = observer
        .receive()
        .await
        .expect("inactivity receives the state changed by the earlier deadline");
    let exhausted = observer.receive().await;
    assert_eq!(first.from, root.address());
    assert_eq!(second.from, root.address());
    assert_eq!((first.message, second.message), (1, 11));
    assert!(exhausted.is_none());
}
