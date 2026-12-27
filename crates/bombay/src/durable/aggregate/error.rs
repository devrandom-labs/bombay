//! Why a call on a hosted aggregate Entity did not return its answer.

use core::fmt;

use mnesis::Version;
use mnesis_store::{AppendError, StreamKey};

use crate::entity::Refusal;
use crate::entity::durable::InterruptedBy;
use crate::interface::ExternalActorError;
use crate::ports::outbox::OwnedDeliveryToken;
use crate::ports::reminder::{OwnedReminderToken, ReminderRefusal};

use super::super::error_cause::SharedError;
use super::super::{
    Accepted, AdvanceError, Hosted, HostingEpoch, IssueError, OrdinaryCommandId, ReceiptMismatch,
    Resolution,
};
use super::{Recorded, SubmittedIdentity};

/// A commit whose outcome Bombay could not establish (Law 2: never reported
/// as proven non-execution).
#[derive(Debug)]
pub enum Uncertainty {
    /// The store returned an error after the write was submitted.
    Store(Box<AppendError<SharedError>>),
    /// The job that submitted the write panicked or was lost.
    Interrupted(InterruptedBy),
}

/// Why an [`EntityRef`](super::EntityRef) call did not return a decision.
#[derive(thiserror::Error)]
pub enum EntityError<A: Hosted> {
    /// No caller identity could be allocated; nothing was sent.
    #[error("no caller identity could be allocated")]
    Allocation(#[source] ExternalActorError),
    /// The Entity directory refused admission; the command did not run.
    #[error("the Entity refused admission: {0:?}")]
    Refused(Refusal),
    /// The directory's activation identities are exhausted; nothing ran.
    #[error("activation identities are exhausted")]
    ActivationIdsExhausted,
    /// The directory's dispatch identities are exhausted; nothing ran.
    #[error("dispatch identities are exhausted")]
    DispatchIdsExhausted,
    /// The Entity retired with the call unread; the command did not run.
    #[error("the Entity discarded the call before running it")]
    Declined,
    /// The Entity was already running a command; this one did not run.
    #[error("the Entity was busy; the command did not run")]
    Busy,
    /// The job stopped before it submitted any write.
    #[error("the job stopped before submitting the command")]
    Interrupted(InterruptedBy),
    /// The write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover`]: pass `command` and `&[]` when the
    /// call came from [`EntityRef::handle`], or the canonical payload passed
    /// to [`EntityRef::handle_with_id`]. When the call came from
    /// [`EntityRef::handle_with_outbox`] or [`EntityRef::handle_with_id_and_outbox`],
    /// resolve with [`EntityRef::recover_with_outbox`]. When the call came from
    /// [`EntityRef::handle_with_reminders`] or [`EntityRef::handle_with_id_and_reminders`],
    /// resolve with [`EntityRef::recover_with_reminders`].
    ///
    /// [`EntityRef::recover`]: super::EntityRef::recover
    /// [`EntityRef::handle`]: super::EntityRef::handle
    /// [`EntityRef::handle_with_id`]: super::EntityRef::handle_with_id
    /// [`EntityRef::handle_with_outbox`]: super::EntityRef::handle_with_outbox
    /// [`EntityRef::handle_with_id_and_outbox`]: super::EntityRef::handle_with_id_and_outbox
    /// [`EntityRef::recover_with_outbox`]: super::EntityRef::recover_with_outbox
    /// [`EntityRef::handle_with_reminders`]: super::EntityRef::handle_with_reminders
    /// [`EntityRef::handle_with_id_and_reminders`]: super::EntityRef::handle_with_id_and_reminders
    /// [`EntityRef::recover_with_reminders`]: super::EntityRef::recover_with_reminders
    #[error("command `{command:?}` may or may not have committed")]
    Uncertain {
        /// The identity under which the write was submitted.
        command: OrdinaryCommandId,
        /// Why the outcome could not be observed.
        cause: Uncertainty,
    },
    /// An inbound outbox delivery write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover_outbox_delivery`](super::EntityRef::recover_outbox_delivery).
    #[error("outbox delivery `{token:?}` may or may not have committed")]
    UncertainDelivery {
        /// The delivery token under which the recipient write was submitted.
        token: Box<OwnedDeliveryToken>,
        /// Why the outcome could not be observed.
        cause: Uncertainty,
    },
    /// A claimed reminder arrived on a cold or passivated Entity whose stream still holds `observed`.
    ///
    /// Call [`EntityRef::activate`](super::EntityRef::activate) to rehydrate the Entity and adopt/deliver at the active epoch.
    #[error("entity writer is not active (stream holds epoch {observed:?})")]
    WriterNotActive {
        /// The hosting epoch currently held on the stream.
        observed: HostingEpoch,
    },
    /// A reminder delivery or recovery was refused by Layer 2a authority, claim, or scope checks.
    #[error("reminder delivery refused: {0:?}")]
    ReminderRefused(ReminderRefusal),
    /// A claimed reminder delivery write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover_reminder_delivery`](super::EntityRef::recover_reminder_delivery).
    #[error("reminder delivery `{token:?}` may or may not have committed")]
    UncertainReminder {
        /// The reminder occurrence token under which the delivery write was submitted.
        token: Box<OwnedReminderToken>,
        /// Why the outcome could not be observed.
        cause: Uncertainty,
    },
    /// A saga reaction to one upstream event was submitted and its outcome is unknown.
    ///
    /// The saga cursor resubmits the reaction under the same receipt key, so the store
    /// answers a reaction that did commit from its record instead of deciding it again.
    #[error(
        "the saga reaction to `{origin_stream}` at version {origin_version} may or may not have committed"
    )]
    UncertainReaction {
        /// The stream of the upstream event the reaction answers.
        origin_stream: StreamKey,
        /// The version of that upstream event on its stream.
        origin_version: Version,
        /// Why the outcome could not be observed.
        cause: Uncertainty,
    },
    /// The store committed the command with a receipt that did not match the prepared write.
    #[error("the store committed the command with a mismatched receipt: {mismatch:?}")]
    ReceiptMismatch {
        /// The committed decision (boxed so `size_of::<EntityError<A>>()` stays bounded
        /// independent of `size_of::<A::State>()`).
        accepted: Box<Accepted<A::State>>,
        /// How the receipt differed from the prepared write.
        mismatch: ReceiptMismatch,
    },
    /// A freshly issued identity was already recorded.
    #[error("an earlier command holds this command identity")]
    Duplicate(Recorded),
    /// The command identity could not be issued.
    #[error("the command identity could not be issued: {0:?}")]
    Issue(IssueError),
    /// The command window could not be advanced.
    #[error("the command window could not be advanced: {0:?}")]
    Advance(AdvanceError),
    /// The guarded inbox stopped the command with typed evidence.
    #[error("the store stopped the command with typed evidence")]
    Store(Box<Resolution<A>>),
    /// The store family was fail-closed poisoned by a fatal durability fault (`B5`).
    #[error("the store family was fail-closed poisoned by a fatal durability fault")]
    StorePoisoned,
}

impl<A: Hosted> EntityError<A> {
    /// Why a call that expected another resolution stopped with this one.
    pub(in crate::durable) fn stopped(
        resolution: Resolution<A>,
        submitted: Option<SubmittedIdentity>,
    ) -> Self {
        match (resolution, submitted) {
            (Resolution::Uncertain(cause), Some(submitted)) => {
                Self::uncertain(submitted, Uncertainty::Store(Box::new(cause)))
            }
            (Resolution::WriterNotActive { observed }, _) => Self::WriterNotActive { observed },
            (Resolution::ReminderRefused(refusal), _) => Self::ReminderRefused(refusal),
            (Resolution::Advance(cause), _) => Self::Advance(cause),
            (Resolution::StorePoisoned, _) => Self::StorePoisoned,
            (other, _) => Self::Store(Box::new(other)),
        }
    }

    /// The job was lost after it may have submitted the write named by `submitted`.
    pub(in crate::durable) fn lost(
        cause: InterruptedBy,
        submitted: Option<SubmittedIdentity>,
    ) -> Self {
        match submitted {
            Some(submitted) => Self::uncertain(submitted, Uncertainty::Interrupted(cause)),
            None => Self::Interrupted(cause),
        }
    }

    fn uncertain(submitted: SubmittedIdentity, cause: Uncertainty) -> Self {
        match submitted {
            SubmittedIdentity::Ordinary(command) => Self::Uncertain { command, cause },
            SubmittedIdentity::OutboxDelivery(token) => Self::UncertainDelivery { token, cause },
            SubmittedIdentity::ReminderDelivery(token) => Self::UncertainReminder { token, cause },
            SubmittedIdentity::SagaReaction {
                origin_stream,
                origin_version,
            } => Self::UncertainReaction {
                origin_stream,
                origin_version,
                cause,
            },
        }
    }
}

impl<A: Hosted> fmt::Debug for EntityError<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation(cause) => formatter.debug_tuple("Allocation").field(cause).finish(),
            Self::Refused(refusal) => formatter.debug_tuple("Refused").field(refusal).finish(),
            Self::ActivationIdsExhausted => formatter.write_str("ActivationIdsExhausted"),
            Self::DispatchIdsExhausted => formatter.write_str("DispatchIdsExhausted"),
            Self::Declined => formatter.write_str("Declined"),
            Self::Busy => formatter.write_str("Busy"),
            Self::Interrupted(cause) => formatter.debug_tuple("Interrupted").field(cause).finish(),
            Self::Uncertain { command, cause } => formatter
                .debug_struct("Uncertain")
                .field("command", command)
                .field("cause", cause)
                .finish(),
            Self::UncertainDelivery { token, cause } => formatter
                .debug_struct("UncertainDelivery")
                .field("token", token)
                .field("cause", cause)
                .finish(),
            Self::WriterNotActive { observed } => formatter
                .debug_struct("WriterNotActive")
                .field("observed", observed)
                .finish(),
            Self::ReminderRefused(refusal) => formatter
                .debug_tuple("ReminderRefused")
                .field(refusal)
                .finish(),
            Self::UncertainReminder { token, cause } => formatter
                .debug_struct("UncertainReminder")
                .field("token", token)
                .field("cause", cause)
                .finish(),
            Self::UncertainReaction {
                origin_stream,
                origin_version,
                cause,
            } => formatter
                .debug_struct("UncertainReaction")
                .field("origin_stream", origin_stream)
                .field("origin_version", origin_version)
                .field("cause", cause)
                .finish(),
            Self::ReceiptMismatch { accepted, mismatch } => formatter
                .debug_struct("ReceiptMismatch")
                .field("accepted", &accepted.kind())
                .field("mismatch", mismatch)
                .finish(),
            Self::Duplicate(recorded) => {
                formatter.debug_tuple("Duplicate").field(recorded).finish()
            }
            Self::Issue(cause) => formatter.debug_tuple("Issue").field(cause).finish(),
            Self::Advance(cause) => formatter.debug_tuple("Advance").field(cause).finish(),
            Self::Store(resolution) => {
                let reason = match resolution.as_ref() {
                    Resolution::Committed { .. } => "Committed",
                    Resolution::Rejected(_) => "Rejected",
                    Resolution::Current(_) => "Current",
                    Resolution::Version(_) => "Version",
                    Resolution::HostingEpoch(_) => "HostingEpoch",
                    Resolution::Activated(_) => "Activated",
                    Resolution::WriterNotActive { .. } => "WriterNotActive",
                    Resolution::ReminderRefused(_) => "ReminderRefused",
                    Resolution::ReminderStore(_) => "ReminderStore",
                    Resolution::Recovered { .. } => "Recovered",
                    Resolution::Missing => "Missing",
                    Resolution::Advance(_) => "Advance",
                    Resolution::Retention(_) => "Retention",
                    Resolution::Unreadable(_) => "Unreadable",
                    Resolution::Read(_) => "Read",
                    Resolution::Policy { .. } => "Policy",
                    Resolution::PolicyChanged { .. } => "PolicyChanged",
                    Resolution::Inbox(_) => "Inbox",
                    Resolution::Authority(_) => "Authority",
                    Resolution::Conflict { .. } => "Conflict",
                    Resolution::Regressed { .. } => "Regressed",
                    Resolution::ReplayRead { .. } => "ReplayRead",
                    Resolution::Quarantined(_) => "Quarantined",
                    Resolution::Prepare(_) => "Prepare",
                    Resolution::Uncertain(_) => "Uncertain",
                    Resolution::StorePoisoned => "StorePoisoned",
                };
                formatter.debug_tuple("Store").field(&reason).finish()
            }
            Self::StorePoisoned => formatter.write_str("StorePoisoned"),
        }
    }
}
