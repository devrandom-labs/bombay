#![allow(
    dead_code,
    reason = "each template suite uses only its own fixture operations"
)]

use crate::application_support::RootTerminal;
use bombay::behavior::{BehaviorSettlements, MessageProtocol, Never, Protocol};
use bombay::{
    ActorNotificationReceipts, ApplicationOutcome, ApplicationParts, ExternalActor, ExternalTarget,
    MailAddr, WorkOutcome,
};
use core::fmt::Display;
use core::future::Future;
use core::time::Duration;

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
        .unwrap_or_else(|error| panic!("the live root refused the command: {error}"));
}

pub(crate) async fn reply<Message: Send>(caller: &mut ExternalActor<Inbox<Message>>) -> Message {
    let reply = caller.receive().await.expect("the live root sends a reply");
    assert_eq!(reply.from, MailAddr::APPLICATION_ROOT);
    reply.message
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
        "the joined root sent an unexpected delivery"
    );
}

pub(crate) async fn joined<Inputs, Work, Output, Staging, Prepared, Actor, StartError>(
    run: impl Future<
        Output = Result<
            ApplicationOutcome<
                WorkOutcome<Inputs, Work, Output, (), Staging, Prepared>,
                RootTerminal<Actor>,
                (),
            >,
            StartError,
        >,
    >,
) -> (Output, RootTerminal<Actor>)
where
    Actor: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    let outcome = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("application work and root retirement must finish")
        .unwrap_or_else(|_| panic!("the application enters the Tokio host"));
    let ApplicationParts {
        disposition: work,
        root_report: _report,
        root,
        notifications,
        families: (),
    } = outcome.into_parts();
    let WorkOutcome::Completed {
        output,
        cleanup: Ok(()),
    } = work
    else {
        panic!("the application completes its work and cleanup");
    };
    assert!(matches!(
        notifications,
        Ok(ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        })
    ));
    let terminal = root.expect("the joined root remains independently receivable");
    assert_eq!(terminal.origin.address(), MailAddr::APPLICATION_ROOT);
    (output, terminal)
}
