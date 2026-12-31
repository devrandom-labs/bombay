//! Why a call on a hosted aggregate Entity did not return its answer.

use core::fmt;

use mnesis::Version;
use mnesis_store::{AppendError, StreamKey};

use crate::entity::Refusal;
use crate::entity::durable::InterruptedBy;
use crate::interface::ExternalActorError;
use crate::ports::job::{JobId, Occurrence};

use super::super::error_cause::SharedError;
use super::super::job::receipt::JobReceiptKey;
use super::super::{
    Accepted, AdvanceError, Hosted, IssueError, OrdinaryCommandId, ReceiptMismatch, Resolution,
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
    /// The node that serves the Entity did not answer a routed command, or could not tell.
    Forwarded(Box<SharedError>),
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
    /// to [`EntityRef::handle_with_id`].
    ///
    /// [`EntityRef::recover`]: super::EntityRef::recover
    /// [`EntityRef::handle`]: super::EntityRef::handle
    /// [`EntityRef::handle_with_id`]: super::EntityRef::handle_with_id
    #[error("command `{command:?}` may or may not have committed")]
    Uncertain {
        /// The identity under which the write was submitted.
        command: OrdinaryCommandId,
        /// Why the outcome could not be observed.
        cause: Uncertainty,
    },
    /// The write that applies a job was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover_job`](super::EntityRef::recover_job), or
    /// deliver the job again: a delivery that did commit is answered from its record.
    #[error("job `{id}` at {occurrence:?} may or may not have been applied")]
    UncertainJob {
        /// The job whose write was submitted.
        id: JobId,
        /// Which run of the job it was.
        occurrence: Occurrence,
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
    Store(#[source] Box<Resolution<A>>),
    /// The store proves the call did nothing, for a passing cause. The same call may be repeated.
    #[error("the store did not apply the call: {0}")]
    NotApplied(#[source] SharedError),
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
            (Resolution::NotApplied(cause), _) => Self::NotApplied(cause),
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
            SubmittedIdentity::JobDelivery(JobReceiptKey { id, occurrence, .. }) => {
                Self::UncertainJob {
                    id,
                    occurrence,
                    cause,
                }
            }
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
            Self::UncertainJob {
                id,
                occurrence,
                cause,
            } => formatter
                .debug_struct("UncertainJob")
                .field("id", id)
                .field("occurrence", occurrence)
                .field("cause", cause)
                .finish(),
            Self::NotApplied(cause) => formatter.debug_tuple("NotApplied").field(cause).finish(),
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
            Self::Store(resolution) => formatter
                .debug_tuple("Store")
                .field(&resolution.reason())
                .finish(),
            Self::StorePoisoned => formatter.write_str("StorePoisoned"),
        }
    }
}
