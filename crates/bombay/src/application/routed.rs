//! Delivery to an actor that is not reached at a mailbox of its own protocol.

use core::future::Future;
use core::pin::Pin;

use communication::UserPriority;

use super::actor::{LocalCallError, LocalTrySendError};
use crate::address::MailAddr;
use crate::local::reply::Reply;

/// One call on its way to an actor that is not reached at its own mailbox.
pub(crate) struct CallSubmission<Call> {
    pub(crate) origin: MailAddr,
    /// The lane the call travels on.
    pub(crate) priority: UserPriority,
    pub(crate) call: Call,
    /// Reports a refusal the target decides only after admission.
    pub(crate) refusal: Reply<LocalCallError>,
}

/// Admits a call only if its target has room now.
pub(crate) trait AttemptTarget<Call: Send + 'static>: Send + Sync + 'static {
    /// Admit the call, or return it.
    fn try_submit(&self, submission: CallSubmission<Call>) -> Result<(), LocalTrySendError<Call>>;
}

/// One routed submission in flight.
pub(crate) type RoutedSubmission<'a> =
    Pin<Box<dyn Future<Output = Result<(), LocalCallError>> + Send + 'a>>;

/// Dyn-compatible delivery target a [`LocalClient`](super::LocalClient) holds
/// for an actor whose route names a type the actor does not determine: the key
/// of a keyed pool or a virtual-actor family, the group a supervised member
/// belongs to, or the flow function of a fair pool. Every other route is a
/// variant of the client's own target. Generated `#[bombay::actor]` clients work
/// unchanged.
pub(crate) trait RoutedTarget<Call: Send + 'static>: AttemptTarget<Call> {
    /// Admit the call, waiting for room.
    fn submit(&self, submission: CallSubmission<Call>) -> RoutedSubmission<'_>;
}
