//! Local actor call and non-waiting delivery refusal types.

use core::fmt;
use core::time::Duration;

use behavior::AllocationRejection;
use behavior_actors::pool::queue::{AdmissionRejection, QueuedReturnReason};
use behavior_actors::pool::router::{KeyedAdmissionRejection, KeyedQueuedReturnReason};
use behavior_actors::routing::BatcherRejection;
use communication::TrySendError;

use crate::interface::ExternalActorError;

/// Why a local call or send produced no value.
///
/// Every variant except `Unanswered` proves the method never ran. `Unanswered`
/// means the actor received the call and ended without answering it: it failed
/// while handling the call, or dropped the call's reply.
#[derive(Debug, thiserror::Error)]
pub enum LocalCallError {
    /// No caller identity could be allocated; nothing was delivered.
    #[error("the application could not allocate a caller identity")]
    Allocation(#[source] ExternalActorError),
    /// The actor no longer admits messages; nothing was delivered.
    #[error("the actor no longer admits messages")]
    Closed,
    /// A pool that sheds on overload had no room in its mailbox, or a member of
    /// a supervisor group was being replaced; nothing was delivered, and a
    /// later attempt can succeed.
    #[error("the actor cannot take the call now")]
    Full,
    /// The pool refused the call at admission; no worker received it.
    #[error("the pool refused the call at admission: {0:?}")]
    Refused(AdmissionRejection),
    /// The pool returned the queued call before any worker received it.
    #[error("the pool returned the queued call unassigned: {0:?}")]
    Returned(QueuedReturnReason),
    /// The keyed pool refused the call at admission; no worker received it.
    #[error("the keyed pool refused the call at admission: {0:?}")]
    KeyedRefused(KeyedAdmissionRejection),
    /// The keyed pool returned the queued call unassigned; no worker received it.
    #[error("the keyed pool returned the queued call unassigned: {0:?}")]
    KeyedReturned(KeyedQueuedReturnReason),
    /// The batcher in front of a pool could not hold the call; no worker
    /// received it.
    #[error("the pool's batcher refused the call: {0:?}")]
    BatchRefused(BatcherRejection),
    /// The call's partition has used its rate; nothing was delivered.
    #[error("the call's partition is over its rate; the next call is admitted in {retry_after:?}")]
    Throttled {
        /// How long until the partition admits its next call.
        retry_after: Duration,
    },
    /// The rate limiter tracks as many partitions as its policy allows, and
    /// this call names another; nothing was delivered.
    #[error("the rate limiter tracks no further partition")]
    RatePartitionsExhausted,
    /// The actor holds calls until it is ready, and its stash is full.
    #[error("the actor's stash of held calls is full")]
    StashFull,
    /// The actor received the call and ended it without a value.
    #[error("the actor ended the call without answering")]
    Unanswered,
    /// The actor retired before reading the call; the method never ran.
    #[error("the actor retired with the call unread in its mailbox")]
    Unread,
}

impl LocalCallError {
    /// Whether the actor shed this call under load: the method never ran and
    /// a later attempt can succeed.
    ///
    /// True only for [`Self::Full`], [`Self::StashFull`],
    /// [`Self::Throttled`], [`Self::RatePartitionsExhausted`],
    /// [`Self::BatchRefused`], a full pool backlog, a full keyed-pool role
    /// backlog, an exhausted keyed-pool binding table and a call that waited
    /// in a pool longer than its `max_queue_dwell`. A pool that is shutting
    /// down or has no recoverable worker is not overloaded.
    #[must_use]
    pub const fn is_overloaded(&self) -> bool {
        matches!(
            self,
            Self::Full
                | Self::StashFull
                | Self::Throttled { .. }
                | Self::RatePartitionsExhausted
                | Self::BatchRefused(_)
                | Self::Refused(AdmissionRejection::BacklogFull)
                | Self::Returned(QueuedReturnReason::DwellExceeded)
                | Self::KeyedReturned(KeyedQueuedReturnReason::DwellExceeded)
                | Self::KeyedRefused(
                    KeyedAdmissionRejection::RoleBacklogFull
                        | KeyedAdmissionRejection::BindingCapacityExhausted
                )
        )
    }
}

/// Why a non-waiting local attempt delivered nothing.
///
/// Every variant returns the original message and proves the actor did not
/// receive it. `Debug` omits the message, so the message needs no `Debug` bound.
#[derive(thiserror::Error)]
pub enum LocalTrySendError<Message> {
    /// No caller identity could be allocated.
    #[error("the application could not allocate a caller identity")]
    Allocation {
        /// The undelivered message.
        message: Message,
        /// The exact allocation refusal.
        #[source]
        cause: ExternalActorError,
    },
    /// The mailbox cannot take the message now; a later attempt can succeed.
    ///
    /// A virtual actor also reports this while it activates or passivates,
    /// and a member of a supervisor group while it is being replaced.
    #[error("the actor's mailbox is full")]
    Full(Message),
    /// The actor no longer admits messages.
    #[error("the actor no longer admits messages")]
    Closed(Message),
}

impl<Message> LocalTrySendError<Message> {
    pub(crate) const fn unallocated(message: Message, rejection: AllocationRejection) -> Self {
        Self::Allocation {
            message,
            cause: ExternalActorError::Allocation(rejection),
        }
    }

    /// Report a refused waiting submission and dispose its call: a non-generic
    /// error cannot carry the typed call back.
    pub(crate) fn shed(self) -> LocalCallError {
        match self {
            Self::Allocation { cause, .. } => LocalCallError::Allocation(cause),
            Self::Full(_) => LocalCallError::Full,
            Self::Closed(_) => LocalCallError::Closed,
        }
    }

    /// Recover the undelivered message.
    #[must_use]
    pub fn into_message(self) -> Message {
        match self {
            Self::Allocation { message, .. } | Self::Full(message) | Self::Closed(message) => {
                message
            }
        }
    }

    /// Project the undelivered message, keeping why it was refused.
    #[must_use]
    pub fn map_message<Projected>(
        self,
        project: impl FnOnce(Message) -> Projected,
    ) -> LocalTrySendError<Projected> {
        match self {
            Self::Allocation { message, cause } => LocalTrySendError::Allocation {
                message: project(message),
                cause,
            },
            Self::Full(message) => LocalTrySendError::Full(project(message)),
            Self::Closed(message) => LocalTrySendError::Closed(project(message)),
        }
    }
}

impl<Message> From<TrySendError<Message>> for LocalTrySendError<Message> {
    fn from(refused: TrySendError<Message>) -> Self {
        match refused {
            TrySendError::Full(message) => Self::Full(message),
            TrySendError::Closed(message) => Self::Closed(message),
        }
    }
}

impl<Message> fmt::Debug for LocalTrySendError<Message> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation { cause, .. } => formatter
                .debug_struct("Allocation")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Full(_) => formatter.debug_struct("Full").finish_non_exhaustive(),
            Self::Closed(_) => formatter.debug_struct("Closed").finish_non_exhaustive(),
        }
    }
}
