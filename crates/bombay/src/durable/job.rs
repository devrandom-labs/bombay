//! Durable job queues ([`OpenApp::job_queue`](crate::OpenApp::job_queue)).
//!
//! A queue is one state table. A row holds one job: what it carries, when it next needs
//! attention, who runs it and how often it was tried. Jobs come from the committed events of
//! aggregates, from callers and from the writes of [`DurableState`](super::DurableState)
//! entities. A runner in each hosting process claims due rows, gives them to the queue's
//! [`JobWorker`](crate::ports::job::JobWorker) and records how each attempt ended.
//!
//! A job runs at least once. An Entity that applies it through
//! [`EntityRef::handle_job`](super::EntityRef::handle_job) applies it exactly once.

use core::time::Duration;

use crate::ports::job::JobOutcome;

pub use codec::{OlderPayloadDecoder, decode_job_payload};
pub use draft::{JobChange, JobDraft};
pub use hosting::{InvalidJobQueue, JobQueueHosting};
pub use intake::IntakeStart;
pub use queue::{Cancelled, Enqueued, JobQueue, JobQueueError, JobStatus};
pub use sources::{FedBy, JobSource};

pub(in crate::durable) use change_plan::PlanStop;
pub(crate) use hosting::{JobQueueContext, OpenedJobQueue};
pub(crate) use intake::{JobIntake, JobIntakeRefusal, OpenedIntake};
pub(crate) use keys::JobQueueKeys;
pub(crate) use runner::JobRunner;
pub(crate) use sources::JobSources;

mod attempt;
mod change_plan;
pub(in crate::durable) mod codec;
pub(in crate::durable) mod digest;
mod draft;
mod hosting;
mod intake;
pub(in crate::durable) mod keys;
pub(in crate::durable) mod queue;
pub(in crate::durable) mod receipt;
pub(in crate::durable) mod recipient;
mod runner;
mod sources;

/// How long a worker waits before it offers a job again to an Entity whose queue has not
/// caught up.
const INTAKE_WAIT: Duration = Duration::from_secs(1);

/// Why an Entity did not apply a job it had set for itself. Nothing was written.
///
/// It is the source of the [`EntityError`](super::EntityError) that carries it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum JobRefusal {
    /// The queue has not yet absorbed this Entity's latest events, one of which may have
    /// cancelled or replaced the job.
    ///
    /// A worker may return the error as it is: the queue runs the job again without
    /// marking a previously resolved attempt unresolved (unless uncertain remote dispatch
    /// already ran in the same attempt).
    #[error("the job's queue has not absorbed the Entity's latest events")]
    IntakeBehind,
    /// The queue no longer runs this occurrence: the job was cancelled, replaced, settled
    /// or claimed again.
    #[error("the job's queue no longer runs this occurrence of the job")]
    Superseded,
}

impl JobRefusal {
    /// What the worker should report.
    pub const fn outcome(self) -> JobOutcome {
        match self {
            Self::IntakeBehind => JobOutcome::Later(INTAKE_WAIT),
            Self::Superseded => JobOutcome::Done,
        }
    }
}
