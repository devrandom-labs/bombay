//! What a command of a [`DurableState`] entity decides.

use core::any::type_name;
use core::fmt;

use serde::Serialize;
use tokio::sync::oneshot;

use super::super::error_cause::SharedError;
use super::super::job::queue::StateJob;
use super::super::job::{JobChange, JobQueue};
use super::DurableState;
use crate::ports::job::{JobQueueSchema, PersistentTimestamp};

/// One command of a [`DurableState`] entity.
///
/// `decide` must be pure: it performs no I/O and reads no clock.
pub trait StateCommand<M: DurableState>: Send + 'static {
    type Reply: Send + 'static;

    /// Decide against the stored state, which is `None` when no row exists or the row has
    /// expired.
    ///
    /// # Errors
    /// An error refuses the command and writes nothing.
    fn decide(self, state: Option<&M>) -> Result<StateEffect<M, Self::Reply>, M::Error>;
}

/// What happens to the stored state.
pub(super) enum StateChange<M> {
    Keep,
    Persist(M),
    Delete,
}

/// What a command decided. The caller gets the reply once the write is confirmed.
#[must_use]
pub struct StateEffect<M: DurableState, Reply> {
    change: StateChange<M>,
    expires_at: Option<PersistentTimestamp>,
    jobs: Result<Vec<StateJob>, SharedError>,
    reply: Reply,
}

impl<M: DurableState, Reply> StateEffect<M, Reply> {
    const fn new(change: StateChange<M>, reply: Reply) -> Self {
        Self {
            change,
            expires_at: None,
            jobs: Ok(Vec::new()),
            reply,
        }
    }

    /// Leave the stored state as it is.
    pub const fn keep(reply: Reply) -> Self {
        Self::new(StateChange::Keep, reply)
    }

    /// Replace the stored state. It does not expire unless [`Self::expiring_at`] says so.
    pub const fn persist(state: M, reply: Reply) -> Self {
        Self::new(StateChange::Persist(state), reply)
    }

    /// Remove the stored state.
    pub const fn delete(reply: Reply) -> Self {
        Self::new(StateChange::Delete, reply)
    }

    /// Let the stored state expire at this instant. After [`Self::keep`] it gives the state
    /// that is stored a new expiry; without a stored state it does nothing.
    pub const fn expiring_at(mut self, at: PersistentTimestamp) -> Self {
        self.expires_at = Some(at);
        self
    }

    /// Enqueue or cancel a job in the same atomic write as the state change.
    pub fn with_job<Q>(mut self, queue: &JobQueue<Q>, change: JobChange<Q>) -> Self
    where
        Q: JobQueueSchema<Payload: Serialize>,
    {
        self.jobs = self.jobs.and_then(|mut jobs| {
            jobs.push(queue.attach(change)?);
            Ok(jobs)
        });
        self
    }
}

impl<M: DurableState, Reply> fmt::Debug for StateEffect<M, Reply> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let change = match self.change {
            StateChange::Keep => "Keep",
            StateChange::Persist(_) => "Persist",
            StateChange::Delete => "Delete",
        };
        formatter
            .debug_struct("StateEffect")
            .field("state", &type_name::<M>())
            .field("change", &change)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// A [`StateEffect`] whose reply was handed over already.
pub(super) struct DecidedState<M> {
    pub(super) change: StateChange<M>,
    pub(super) expires_at: Option<PersistentTimestamp>,
    pub(super) jobs: Result<Vec<StateJob>, SharedError>,
}

/// A command whose reply type is erased, so one entity accepts every command of `M`.
trait DecideState<M: DurableState>: Send {
    fn decide(self: Box<Self>, state: Option<&M>) -> Result<DecidedState<M>, M::Error>;
}

/// A command and where its reply goes. The caller reads the reply only after the entity
/// reports the write as confirmed.
struct Asked<Command, Reply> {
    command: Command,
    reply: oneshot::Sender<Reply>,
}

impl<M, Command> DecideState<M> for Asked<Command, Command::Reply>
where
    M: DurableState,
    Command: StateCommand<M>,
{
    fn decide(self: Box<Self>, state: Option<&M>) -> Result<DecidedState<M>, M::Error> {
        let Self { command, reply } = *self;
        let effect = command.decide(state)?;
        let _caller_gone = reply.send(effect.reply);
        Ok(DecidedState {
            change: effect.change,
            expires_at: effect.expires_at,
            jobs: effect.jobs,
        })
    }
}

/// One command of any type, as the entity receives it.
pub(crate) struct ErasedStateCommand<M: DurableState>(Box<dyn DecideState<M>>);

impl<M: DurableState> ErasedStateCommand<M> {
    pub(super) fn new<Command: StateCommand<M>>(
        command: Command,
        reply: oneshot::Sender<Command::Reply>,
    ) -> Self {
        Self(Box::new(Asked { command, reply }))
    }

    pub(super) fn decide(self, state: Option<&M>) -> Result<DecidedState<M>, M::Error> {
        self.0.decide(state)
    }
}
