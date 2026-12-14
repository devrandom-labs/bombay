use core::fmt;
use std::error::Error;
use std::sync::Arc;
use tokio::sync::mpsc::{Sender, error::TrySendError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// A refused ingress transfer, retaining its original and actual native cause.
///
/// Native callback originals are static; diagnostics omit their payloads and
/// expose the actual native cause through `Error::source`.
pub(super) enum IngressError<Original: 'static> {
    /// No count charge was acquired; the original remains unqueued.
    Capacity {
        #[allow(
            dead_code,
            reason = "retains ownership of the unqueued original until the caller drops it"
        )]
        original: Original,
        cause: TryAcquireError,
    },
    /// The channel refused the original and its acquired count charge.
    Queue {
        cause: TrySendError<Charged<Original>>,
    },
}

impl<Original: 'static> fmt::Display for IngressError<Original> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity { cause, .. } => write!(formatter, "ingress count unavailable: {cause}"),
            Self::Queue { cause } => write!(formatter, "ingress channel refused transfer: {cause}"),
        }
    }
}

impl<Original: 'static> Error for IngressError<Original> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Capacity { cause, .. } => Some(cause),
            Self::Queue { cause } => Some(cause),
        }
    }
}

impl<Original: 'static> fmt::Debug for IngressError<Original> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity { cause, .. } => formatter
                .debug_struct("Capacity")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Queue { cause } => formatter
                .debug_struct("Queue")
                .field("cause", cause)
                .finish(),
        }
    }
}

/// One retained original with the count charge it holds until disposed.
pub(super) struct Charged<Original> {
    // Field order keeps the charge through disposal of the original.
    pub(super) original: Original,
    #[allow(
        dead_code,
        reason = "held for RAII drop order until the original is disposed"
    )]
    pub(super) permit: OwnedSemaphorePermit,
}

/// Retain one original with a nonwaiting count charge without a queue channel.
pub(super) fn try_charge<Original: 'static>(
    capacity: &Arc<Semaphore>,
    original: Original,
) -> Result<Charged<Original>, IngressError<Original>> {
    match Arc::clone(capacity).try_acquire_owned() {
        Ok(permit) => Ok(Charged { original, permit }),
        Err(cause) => Err(IngressError::Capacity { original, cause }),
    }
}

/// Transfer one original and its count charge without waiting or copying it.
///
/// `capacity` counts queued, active and acquired-but-unread originals across
/// the channels sharing it. Keep each received [`Charged`] intact until that
/// original is disposed; field order disposes the original before its permit.
/// A channel refusal retains the charge beside the refused original.
pub(super) fn try_retain_charged<Original: 'static>(
    ingress: &Sender<Charged<Original>>,
    capacity: &Arc<Semaphore>,
    original: Original,
) -> Result<(), IngressError<Original>> {
    ingress
        .try_send(try_charge(capacity, original)?)
        .map_err(|cause| IngressError::Queue { cause })
}
