//! One dispatched command: awaited until settled, or offered without waiting.

use core::future::Future;
use core::hash::Hash;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::sync::{PoisonError, Weak};

use behavior::Protocol;
use communication::TrySendError;

#[cfg(feature = "durable")]
use super::EntityReceptionist;
use super::{
    ActivationId, AdmissionFailure, DispatchId, EntityAdmission, EntityId, EntityRuntime,
    LocalEntityRuntime, Refusal, Runtime, SlotSettlement,
};
use crate::address::MailAddr;
use crate::entity::bombay::CommandOrigin;
use crate::local::endpoint::ActorRef;
use crate::observe::AffineObservation;

pub(crate) struct DispatchWait<Identity, Command, Port>
where
    Identity: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Identity, Command>,
{
    pub(super) observation: AffineObservation<Result<(), AdmissionFailure<Command>>>,
    pub(super) entity_id: EntityId<Identity>,
    pub(super) activation_id: Option<ActivationId>,
    pub(super) dispatch_id: DispatchId,
    pub(super) runtime: Weak<Runtime<Identity, Command, Port>>,
}

// The observation owns its pinned state in a heap-stable slot and is Unpin.
// No other field is projected as pinned or refers into this future.
impl<Identity, Command, Port> Unpin for DispatchWait<Identity, Command, Port>
where
    Identity: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Identity, Command>,
{
}

impl<Identity, Command, Port> DispatchWait<Identity, Command, Port>
where
    Identity: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Identity, Command>,
{
    /// Leave the command with the directory unless it was refused at once.
    fn detach(mut self) -> Result<(), AdmissionFailure<Command>> {
        let settled = Pin::new(&mut self).poll(&mut Context::from_waker(Waker::noop()));
        // Dropping an armed wait would cancel the waiter it admitted, and lock admission.
        self.activation_id = None;
        match settled {
            Poll::Ready(outcome) => outcome,
            Poll::Pending => Ok(()),
        }
    }
}

impl<Identity, Command, Port> Future for DispatchWait<Identity, Command, Port>
where
    Identity: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Identity, Command>,
{
    type Output = Result<(), AdmissionFailure<Command>>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let observation = Pin::new(&mut this.observation);
        match observation.poll(context) {
            Poll::Ready(result) => {
                this.activation_id.take();
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<Identity, Command, Port> Drop for DispatchWait<Identity, Command, Port>
where
    Identity: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Identity, Command>,
{
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade()
            && let Some(activation_id) = self.activation_id.take()
        {
            let admission = runtime
                .admission
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*admission, EntityAdmission::Closed) {
                return;
            }
            let decision =
                runtime
                    .directory
                    .cancel_waiter(&self.entity_id, activation_id, self.dispatch_id);
            runtime.interpret(decision);
        }
    }
}

impl<Id, Command, Port> EntityRuntime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Admit `command` at once, or return it.
    ///
    /// A dormant entity keeps the command as a waiter of the activation it
    /// starts; a later activation failure is not reported. Until every earlier
    /// dispatched command reached the mailbox, an offer is [`Refusal::Busy`],
    /// so it never overtakes one on its own lane.
    pub(crate) fn offer<Target>(
        &self,
        origin: CommandOrigin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<(), AdmissionFailure<Command>>
    where
        Port: LocalEntityRuntime<Id, Command, Origin = CommandOrigin, Endpoint = ActorRef<Target>>,
        Target: Protocol<Addr = MailAddr, Msg = Command>,
    {
        // Held across the attempt: a drain starts under this lock, so its
        // processing fence always follows a command admitted here.
        let admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Err(AdmissionFailure::Refused {
                command,
                reason: Refusal::Shutdown,
            });
        }
        let reason = match self.inner.directory.settlement(&entity_id) {
            SlotSettlement::Settled => {
                let wait = self.dispatch_under(&admission, origin, entity_id, command)?;
                return wait.detach();
            }
            SlotSettlement::Fence(endpoint) => {
                return endpoint
                    .try_send_at(origin.priority, origin.address, command)
                    .map_err(|refused| match refused {
                        TrySendError::Full(command) => AdmissionFailure::Refused {
                            command,
                            reason: Refusal::Busy,
                        },
                        TrySendError::Closed(command) => AdmissionFailure::Refused {
                            command,
                            reason: Refusal::Unavailable,
                        },
                    });
            }
            SlotSettlement::Activating | SlotSettlement::Delivering(_) => Refusal::Busy,
            SlotSettlement::Retirement(_) => Refusal::Draining,
        };
        Err(AdmissionFailure::Refused { command, reason })
    }
}

#[cfg(feature = "durable")]
impl<Id, Command, Port> EntityReceptionist<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command, Origin = CommandOrigin>,
{
    pub(crate) fn offer<Target>(
        &self,
        origin: CommandOrigin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<(), AdmissionFailure<Command>>
    where
        Port: LocalEntityRuntime<Id, Command, Endpoint = ActorRef<Target>>,
        Target: Protocol<Addr = MailAddr, Msg = Command>,
    {
        EntityRuntime {
            inner: self.inner.clone(),
        }
        .offer(origin, entity_id, command)
    }

    /// Retire any active resident other than `keep`, returning whether one retired.
    pub(crate) async fn retire_any_except(&self, keep: &EntityId<Id>) -> bool {
        let mut candidates = Vec::new();
        for shard in &self.inner.directory.shards {
            let entries = shard.lock().unwrap_or_else(PoisonError::into_inner);
            for id in entries.keys() {
                if id != keep {
                    candidates.push(id.clone());
                }
            }
        }
        for victim in candidates {
            if self.retire_entity(&victim).await.is_ok() {
                return true;
            }
        }
        false
    }
}
