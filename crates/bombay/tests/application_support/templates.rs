#![allow(
    dead_code,
    reason = "each template suite uses only its own fixture operations"
)]

use bombay::behavior::MessageProtocol;
use bombay::{ExternalActor, ExternalTarget, MailAddr};
use core::fmt::Display;

pub(crate) type Inbox<Message> = MessageProtocol<MailAddr, Message>;
pub(crate) type Route<Message> = bombay::behavior::EstablishedRecipient<Inbox<Message>>;

pub(crate) async fn admit<Replies, Target>(
    caller: &ExternalActor<Inbox<Replies>>,
    target: &Target,
    message: Target::Message,
) where
    Replies: Send,
    Target: ExternalTarget,
    Target::Error: Display,
{
    caller
        .send(target, message)
        .await
        .unwrap_or_else(|error| panic!("the live actor refused the command: {error}"));
}

pub(crate) async fn reply<Message: Send>(caller: &mut ExternalActor<Inbox<Message>>) -> Message {
    caller
        .receive()
        .await
        .expect("the live actor sends a reply")
        .message
}

pub(crate) async fn exchange<Replies, Target>(
    caller: &mut ExternalActor<Inbox<Replies>>,
    target: &Target,
    message: Target::Message,
) -> Replies
where
    Replies: Send,
    Target: ExternalTarget,
    Target::Error: Display,
{
    admit(caller, target, message).await;
    reply(caller).await
}

pub(crate) async fn assert_pending<Message: Send>(caller: &mut ExternalActor<Inbox<Message>>) {
    tokio::select! {
        biased;
        _ = caller.receive() => panic!("no delivery may be available at this point"),
        () = core::future::ready(()) => {}
    }
}

pub(crate) async fn assert_drained<Message: Send>(caller: &mut ExternalActor<Inbox<Message>>) {
    caller.close_admission();
    let extra = caller.receive().await;
    assert!(
        extra.is_none(),
        "the retired actor sent an unexpected delivery"
    );
}
