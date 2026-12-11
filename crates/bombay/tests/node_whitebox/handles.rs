//! Whitebox entry to one started application through its export root's handle.

use futures_util::FutureExt;
use futures_util::future::Shared;
use tokio::sync::oneshot;

use super::{NodeHandle, NodeRun, NodeWork};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::actor::RegisteredActor;
use crate::application::registration::{HasActor, SelectActor};
use crate::application::{App, MailboxCapacity, RunningApp, StartupError};
use crate::behavior::Protocol;
use crate::interface::{ApplicationHandle, ExternalActor, ExternalActorError, InstalledFamilies};
use crate::terminal::{RetiredActor, ShutdownReport};
use crate::termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};

fn handle_observing<Actor, Index, Actors, Store>(
    application: &RunningApp<Actors, Store>,
    joined: Option<Shared<oneshot::Receiver<()>>>,
) -> NodeHandle<Actor>
where
    Actor: RegisteredActor,
    Actors: HasActor<Actor, Index>,
{
    let root = <Actors as SelectActor<Actor, Index>>::started(&application.actors)
        .export
        .as_ref()
        .expect("the suite registers the actor alone, which records its export root");
    let host = application.host();
    ApplicationHandle::new(
        root.endpoint.clone(),
        root.shutdown_control.clone(),
        root.retirement.clone(),
        host.allocations.clone(),
        host.mailbox_capacity,
        InstalledFamilies,
        joined,
    )
}

/// The Node handle of the single-actor registration `Actor`, as a binding receives it
/// but without a cleanup observation.
pub(crate) fn handle<Actor, Index, Actors, Store>(
    application: &RunningApp<Actors, Store>,
) -> NodeHandle<Actor>
where
    Actor: RegisteredActor,
    Actors: HasActor<Actor, Index>,
{
    handle_observing::<Actor, Index, _, _>(application, None)
}

/// Start `application` outside a Node, run `work` with `Actor`'s handle, then join
/// the application's shutdown. The handle observes that join as its cleanup.
pub(crate) async fn run<Actor, Index, Actors, Store, Work, Output>(
    application: App<Actors, Store>,
    work: Work,
) -> Result<NodeRun<Work, Output>, StartupError>
where
    Actor: RegisteredActor,
    Actors: HasActor<Actor, Index>,
    Work: AsyncFnOnce(NodeHandle<Actor>) -> Output,
{
    let application = application.start().await?;
    let (cleaned, cleanup) = oneshot::channel();
    let handle = handle_observing::<Actor, Index, _, _>(&application, Some(cleanup.shared()));
    let output = work(handle).await;
    let shutdown = application.shutdown_with_report().await;
    let (Ok(()) | Err(())) = cleaned.send(());
    Ok(NodeRun {
        work: NodeWork::Completed(output),
        shutdown,
    })
}

/// Address `App` gives its first registered actor: the first allocation of a fresh address space.
pub(crate) const FIRST_ACTOR: MailAddr = MailAddr(1);

/// External mailboxes of one fresh application address space, outside any started application.
pub(crate) struct Externals {
    addresses: ApplicationAddresses,
    capacity: MailboxCapacity,
}

impl Externals {
    pub(crate) fn new(capacity: MailboxCapacity) -> Self {
        Self {
            addresses: ApplicationAddresses::new(),
            capacity,
        }
    }

    /// Establish one external mailbox that receives protocol `P`.
    pub(crate) fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(&self.addresses, self.capacity)
    }
}

/// The first registered actor's joined evidence.
pub(crate) fn root(report: &ShutdownReport) -> &RetiredActor {
    report
        .actors()
        .first()
        .expect("the suite registers one root actor")
}

/// Require one actor to have retired established, without failures and with both
/// of its notifications published.
pub(crate) fn assert_clean(actor: &RetiredActor) {
    assert_eq!(
        actor.retirement(),
        ActorRetirementReport::new(
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound,
        )
    );
    let receipts = actor.notifications();
    assert!(receipts.termination.is_ok());
    assert!(receipts.retirement.is_ok());
}
