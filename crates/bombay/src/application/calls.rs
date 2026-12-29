//! Message-level access to an actor beneath its typed methods.
//!
//! These are free functions, so no name here can hide an actor method of the
//! same name on an [`ActorRef`](crate::ActorRef). The actor type is inferred
//! from the reference; name it as `calls::local::<Counter>(&counter)` where a
//! generic context leaves it open.

use super::actor::{
    CastCalls, ForwardCalls, LocalClient, ProtocolOf, RegisteredActor, TryTellCalls,
};
use super::endpoint::EndpointRef;

/// The message-level client beneath the typed methods.
#[must_use]
pub fn local<A: RegisteredActor>(actor: &impl AsRef<LocalClient<A>>) -> &LocalClient<A> {
    actor.as_ref()
}

/// Non-blocking reply-delegation client for forwarding a
/// [`ReplyHandle`](crate::ReplyHandle) to another actor, worker pool, or keyed
/// pool shard without blocking the sender's mailbox (`B2`).
#[must_use]
pub fn forward<A: ForwardCalls>(actor: &impl AsRef<LocalClient<A>>) -> A::ForwardClient {
    A::ForwardClient::from(actor.as_ref().clone())
}

/// Non-blocking fire-and-forget client for enqueuing `-> ()` method calls onto
/// another actor, worker pool, or keyed pool shard (`B2`).
#[must_use]
pub fn cast<A: CastCalls>(actor: &impl AsRef<LocalClient<A>>) -> A::CastClient {
    A::CastClient::from(actor.as_ref().clone())
}

/// Client whose `-> ()` methods attempt the mailbox at once and return
/// `Result<(), LocalTrySendError<()>>` without waiting for capacity.
///
/// Methods returning a value or taking a [`ReplyHandle`](crate::ReplyHandle)
/// are absent: an attempt observes admission only, never an answer. Every
/// `async fn` method is absent too, even one returning `()`: its effect ends
/// after the turn, which an attempt cannot observe.
///
/// For external boundaries only: a `Service`, an Axum route, an orchestrator.
/// Never call it inside a `Behavior` transition or an actor method, which must
/// stay a pure fold; emit [`cast`] there.
///
/// ```
/// use bombay::prelude::*;
///
/// struct Journal;
/// #[bombay::actor]
/// impl Journal {
///     fn record(&mut self, _entry: String) {}
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut app = App::begin().open().await?;
/// let journal = app.actor(Journal).await?;
/// let app = app.ready().await?;
/// match calls::try_tell(&journal).record("opened".to_owned()) {
///     Ok(()) => {}
///     Err(LocalTrySendError::Full(())) => println!("shed the entry"),
///     Err(refused) => return Err(refused.into()),
/// }
/// app.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[must_use]
pub fn try_tell<A: TryTellCalls>(actor: &impl AsRef<LocalClient<A>>) -> A::TryTellClient {
    A::TryTellClient::from(actor.as_ref().clone())
}

/// The actor's endpoint, addressed by its message protocol alone (`B10`).
///
/// `None` for a pooled, keyed or supervisor-group actor: none of them owns a
/// mailbox of its own protocol.
#[must_use]
pub fn endpoint<A: RegisteredActor>(
    actor: &impl AsRef<LocalClient<A>>,
) -> Option<EndpointRef<ProtocolOf<A>>> {
    let client = actor.as_ref();
    let recipient = client.recipient()?;
    Some(EndpointRef::new(recipient, client.allocations().clone()))
}
