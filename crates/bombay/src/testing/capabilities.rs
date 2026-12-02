use crate::MailboxCapacity;
use crate::actors::external::{Outcome, Service};
use behavior::ActionItem;
use tokio::sync::{Semaphore, mpsc, oneshot};

/// Service that forwards each operation to the test's request queue.
pub type CapabilitySender<Operation, Uncertainty> =
    mpsc::Sender<PendingCapability<Operation, Uncertainty>>;

/// The service and request queue for a test-controlled capability.
pub struct CapabilityHost<Operation: ActionItem, Uncertainty> {
    /// Give this sender to the actor as its capability service.
    pub sender: CapabilitySender<Operation, Uncertainty>,
    /// Receive pending operations here so the test can settle them.
    pub requests: mpsc::Receiver<PendingCapability<Operation, Uncertainty>>,
}

/// Configure the sender as a service and receive each operation in the test.
///
/// A root can use `with_interpreter(move || sender.clone())`. For a topology,
/// put the sender in its interpreter factory and clone it for each actor.
///
/// The queue of unread tickets uses the effective mailbox capacity, capped at
/// Tokio's maximum. Hold a ticket to delay its outcome or settle tickets in any
/// order. Each reply returns to the task that supplied the ticket.
///
/// Sending to a closed request queue or dropping an unanswered ticket fails
/// the corresponding provider task. Tickets already received can still reply
/// after the queue closes. Settle or drop held tickets before waiting for
/// normal actor retirement, which joins their tasks.
#[must_use]
pub fn capability_host<Operation, Uncertainty>(
    capacity: MailboxCapacity,
) -> CapabilityHost<Operation, Uncertainty>
where
    Operation: ActionItem + 'static,
    Operation::Accepted: 'static,
    Operation::Rejection: 'static,
    Uncertainty: Send + 'static,
{
    let (sender, requests) = mpsc::channel(capacity.get().min(Semaphore::MAX_PERMITS));
    CapabilityHost { sender, requests }
}

/// The original operation and the test's single permission to settle it.
///
/// Settlement consumes the ticket, so even a failed delivery ends that
/// permission. A successful send hands the outcome to the provider's reply
/// channel. Wait for an actor action when testing how it handled the outcome.
///
/// ```compile_fail,E0382
/// fn settle_twice<Operation: bombay::behavior::ActionItem, Uncertainty>(
///     ticket: bombay::testing::PendingCapability<Operation, Uncertainty>,
///     refusal: Operation::Rejection,
///     uncertainty: Uncertainty,
/// ) {
///     drop(ticket.reject(refusal));
///     drop(ticket.uncertain(uncertainty));
/// }
/// ```
#[must_use]
pub struct PendingCapability<Operation: ActionItem, Uncertainty> {
    operation: Operation,
    completion: oneshot::Sender<Outcome<Operation, Uncertainty>>,
}

impl<Operation: ActionItem, Uncertainty> PendingCapability<Operation, Uncertainty> {
    /// Inspect the original operation while its provider waits.
    pub const fn operation(&self) -> &Operation {
        &self.operation
    }

    /// Report that the operation completed with this receipt.
    ///
    /// # Errors
    /// Returns the complete outcome if the provider stopped waiting.
    pub fn complete(
        self,
        receipt: Operation::Accepted,
    ) -> Result<(), Outcome<Operation, Uncertainty>> {
        self.completion.send(Outcome::Completed(receipt))
    }

    /// Report that the operation did not take effect.
    ///
    /// # Errors
    /// Returns the original operation and refusal if the provider stopped waiting.
    pub fn reject(
        self,
        reason: Operation::Rejection,
    ) -> Result<(), Outcome<Operation, Uncertainty>> {
        self.completion.send(Outcome::Rejected {
            operation: self.operation,
            reason,
        })
    }

    /// Report that the operation may have taken effect.
    ///
    /// # Errors
    /// Returns the original operation and uncertainty if the provider stopped waiting.
    pub fn uncertain(self, reason: Uncertainty) -> Result<(), Outcome<Operation, Uncertainty>> {
        self.completion.send(Outcome::Uncertain {
            operation: self.operation,
            reason,
        })
    }
}

impl<Operation, Uncertainty> Service<Operation, Uncertainty>
    for CapabilitySender<Operation, Uncertainty>
where
    Operation: ActionItem + 'static,
    Operation::Accepted: 'static,
    Operation::Rejection: 'static,
    Uncertainty: Send + 'static,
{
    type Runner = Self;

    fn prepare(&mut self) -> Self::Runner {
        self.clone()
    }

    async fn run(runner: Self::Runner, operation: Operation) -> Outcome<Operation, Uncertainty> {
        let (completion, reply) = oneshot::channel();
        runner
            .send(PendingCapability {
                operation,
                completion,
            })
            .await
            .expect("the test capability host dropped its receiver");
        reply
            .await
            .expect("the test left a pending capability unanswered")
    }
}
