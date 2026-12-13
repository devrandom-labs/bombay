//! One terminally classified execution directly above the universal Driver.

use core::future::pending;
use core::marker::PhantomData;
use std::thread;

use behavior::{Behavior, Never};
use bombay_engine::{Driver, Environment};

use super::{ActorExecutionOutcome, Retirement};

/// Owns exactly one Driver execution and one terminal retirement capability.
///
/// `ActorExecution` adds no construction, identity, mailbox, publication, executor,
/// or scheduling policy. A later layer may place this future on an executor and
/// supply a retirement implementation owning generation-specific resources.
pub struct ActorExecution<B, E, R>
where
    B: Behavior<Ph = Never>,
    E: Environment<B>,
{
    driver: Driver<B, E>,
    retirement: R,
}

impl<B, E, R> ActorExecution<B, E, R>
where
    B: Behavior<Ph = Never>,
    E: Environment<B>,
{
    /// Bind one already-constructed Driver to one retirement capability.
    pub const fn new(driver: Driver<B, E>, retirement: R) -> Self {
        Self { driver, retirement }
    }
}

impl<B, E, R> ActorExecution<B, E, R>
where
    B: Behavior<Ph = Never>,
    E: Environment<B>,
    R: Retirement<B, E::Residual, B::Error, E::Error, E::RetirementRequest>,
{
    /// Consume and execute this incarnation exactly once.
    ///
    /// Ordinary Driver results are classified and retired before this future
    /// returns. Panic unwinding and cancellation drop the active Driver future
    /// before the terminal guard publishes their classification.
    pub async fn run(self) -> R::Output {
        let Self { driver, retirement } = self;
        let terminal = Terminal::<_, B, E::Residual, B::Error, E::Error, E::RetirementRequest>::new(
            retirement,
        );
        // The original Driver and terminal capability stay owned until the
        // completion barrier yields a genuine residual. An incomplete advanced
        // host cannot trigger a replay of its arbitrary retirement callback.
        let mut driver = Some(driver);
        let mut received = None;
        Driver::receive_run(&mut driver, &mut received).await;
        match received.take() {
            Some(Ok(retirement)) => terminal.complete(retirement.into()),
            incomplete => {
                if let Some(Err(surviving)) = incomplete {
                    let _surviving = driver.insert(surviving);
                }
                pending::<R::Output>().await
            }
        }
    }
}

struct Terminal<R, B, Residual, BehaviorError, ActivationError, Request>
where
    R: Retirement<B, Residual, BehaviorError, ActivationError, Request>,
{
    retirement: Option<R>,
    driver_state: PhantomData<fn(B, Residual, Request)>,
    failure_types: PhantomData<fn(BehaviorError, ActivationError)>,
}

impl<R, B, Residual, BehaviorError, ActivationError, Request>
    Terminal<R, B, Residual, BehaviorError, ActivationError, Request>
where
    R: Retirement<B, Residual, BehaviorError, ActivationError, Request>,
{
    const fn new(retirement: R) -> Self {
        Self {
            retirement: Some(retirement),
            driver_state: PhantomData,
            failure_types: PhantomData,
        }
    }

    fn complete(
        mut self,
        outcome: ActorExecutionOutcome<B, Residual, BehaviorError, ActivationError, Request>,
    ) -> R::Output {
        self.retirement
            .take()
            .expect("terminal retirement is affine")
            .retire(outcome)
    }
}

impl<R, B, Residual, BehaviorError, ActivationError, Request> Drop
    for Terminal<R, B, Residual, BehaviorError, ActivationError, Request>
where
    R: Retirement<B, Residual, BehaviorError, ActivationError, Request>,
{
    fn drop(&mut self) {
        let Some(retirement) = self.retirement.take() else {
            return;
        };
        let outcome = if thread::panicking() {
            ActorExecutionOutcome::Panicked
        } else {
            ActorExecutionOutcome::Cancelled
        };
        drop(retirement.retire(outcome));
    }
}

#[cfg(test)]
#[path = "../tests/actor_execution_whitebox/mod.rs"]
pub(crate) mod tests;
