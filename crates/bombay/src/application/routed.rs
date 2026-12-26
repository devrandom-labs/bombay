//! Delivery to an actor that is not reached at a mailbox of its own protocol.

use core::future::Future;
use core::pin::Pin;

use super::actor::{LocalCallError, LocalTrySendError};
use crate::address::MailAddr;
use crate::local::reply::Reply;

/// One routed submission in flight.
pub(crate) type RoutedSubmission<'a> =
    Pin<Box<dyn Future<Output = Result<(), LocalCallError>> + Send + 'a>>;

/// Dyn-compatible delivery target a [`LocalClient`](super::LocalClient) holds
/// for an actor reached through another mailbox: one key of a keyed pool or
/// of a virtual-actor family, or one member of a supervisor group behind its
/// stable proxy. Generated `#[bombay::actor]` clients work unchanged.
pub(crate) trait RoutedTarget<Call: Send + 'static>: Send + Sync + 'static {
    /// Admit `call`, waiting for room. `refusal` reports a refusal the
    /// target decides only after admission.
    fn submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> RoutedSubmission<'_>;

    /// Admit `call` only if its target has room now, or return it.
    fn try_submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalTrySendError<Call>>;
}
