//! Owned external operations whose outcomes return to the requesting actor.

use behavior::{
    ActionItem, Here, InterpreterRequest, Never, NoBirthProtocols, OwnedItem, ReturnsToEmitter,
};
use core::future::Future;
use core::marker::PhantomData;

/// Request background execution by an application-configured service.
///
/// Acceptance acknowledges task registration. The native runtime uses the
/// actor's mailbox capacity to cap admission, counting tasks until joined.
/// A full task set rejects the whole unstarted request in the action settlement.
/// A registered task's outcome belongs to the original actor occurrence.
pub struct AsyncRequest<Operation, Uncertainty> {
    operation: Operation,
    uncertainty: PhantomData<fn() -> Uncertainty>,
}

impl<Operation, Uncertainty> AsyncRequest<Operation, Uncertainty> {
    /// Select background execution for the owned operation.
    #[must_use]
    pub const fn new(operation: Operation) -> Self {
        Self {
            operation,
            uncertainty: PhantomData,
        }
    }

    /// Recover the original operation.
    #[must_use]
    pub fn into_operation(self) -> Operation {
        self.operation
    }
}

impl<Operation: ActionItem, Uncertainty> OwnedItem for AsyncRequest<Operation, Uncertainty> {
    type Accepted = ();
    type Rejection = ();
    type Prerequisite = Never;
}

impl<Operation: ActionItem, Uncertainty> InterpreterRequest
    for AsyncRequest<Operation, Uncertainty>
{
    type ReturnToEmitter = ReturnsToEmitter<Outcome<Operation, Uncertainty>, Here>;
    type LogicalProtocols = NoBirthProtocols;
}

/// What the service established about a registered operation.
#[must_use]
pub enum Outcome<Operation: ActionItem, Uncertainty> {
    /// The service observed completion and produced its receipt.
    Completed(Operation::Accepted),
    /// The service established that the operation did not take effect.
    Rejected {
        /// The original operation, available for retry.
        operation: Operation,
        /// The provider's refusal cause.
        reason: Operation::Rejection,
    },
    /// The operation may have taken effect. Reconcile before retrying.
    Uncertain {
        /// The original operation, available for reconciliation.
        operation: Operation,
        /// The provider's uncertainty cause.
        reason: Uncertainty,
    },
}

/// An actor-local service able to prepare independently owned external work.
pub trait Service<Operation: ActionItem, Uncertainty>: Send {
    /// The owned state transferred into one registered task.
    type Runner: Send + 'static;

    /// Obtain the runner promptly and synchronously. Leave I/O to [`Self::run`].
    fn prepare(&mut self) -> Self::Runner;

    /// Run the operation in the registered task.
    ///
    /// Return the original operation in either failure variant. Report
    /// uncertainty when the service cannot establish whether the operation
    /// took effect. Normal retirement joins the task. Set any needed deadline
    /// in the service. Task panics follow the runtime's failure path.
    fn run(
        runner: Self::Runner,
        operation: Operation,
    ) -> impl Future<Output = Outcome<Operation, Uncertainty>> + Send + 'static;
}
