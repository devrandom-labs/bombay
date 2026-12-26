//! Application-owned preparation of workers requested by Behavior Actors.

use core::future::Future;
use core::marker::PhantomData;
use core::ops::ControlFlow;

use behavior::{Behavior, Never};
use behavior_actors::worker::{
    InitialWorkerPreparation, StartingWorkerPreparation, StartupPlan, WorkerPreparation,
    WorkerSource, WorkerSubmission,
};

/// Construct replacement workers with a function or closure.
///
/// A supervisor or pool supplies the worker's role. Return a complete
/// [`WorkerSubmission`], directly or in a fallible `Result`. An error rejects
/// that worker. Use [`WorkerPreparationSource`] for asynchronous construction
/// or whole-source refusal.
///
/// Creating a factory does not call it or start an actor. Bombay calls it only
/// when polling a requested replacement, outside the actor transition.
pub struct WorkerFactory<Role, Factory, Preparation>
where
    Factory: FnMut(&Role) -> Preparation,
    Preparation: InitialWorkerPreparation,
{
    factory: Factory,
    role: PhantomData<fn(&Role) -> Preparation>,
}

impl<Role, Factory, Preparation> WorkerFactory<Role, Factory, Preparation>
where
    Factory: FnMut(&Role) -> Preparation + Send,
    Preparation: InitialWorkerPreparation,
    Preparation::Worker: Behavior + Send,
    Preparation::Plan: StartupPlan,
    Preparation::Rejection: Send,
{
    /// Select the constructor without invoking it or starting an actor.
    #[must_use]
    pub const fn new(factory: Factory) -> Self {
        Self {
            factory,
            role: PhantomData,
        }
    }

    /// Consume this factory and return its original function or closure.
    /// Captured values remain owned; this does not call the factory.
    #[must_use]
    pub fn into_factory(self) -> Factory {
        self.factory
    }
}

impl<Role, Factory, Preparation> WorkerSource<Role, Preparation::Worker, Preparation::Plan>
    for WorkerFactory<Role, Factory, Preparation>
where
    Factory: FnMut(&Role) -> Preparation + Send,
    Preparation: InitialWorkerPreparation,
    Preparation::Worker: Behavior + Send,
    Preparation::Plan: StartupPlan,
    Preparation::Rejection: Send,
{
    type WorkerRejection = Preparation::Rejection;
    type SourceRejection = Never;
}

impl<Role, Factory, Preparation>
    WorkerPreparationSource<Role, Preparation::Worker, Preparation::Plan>
    for WorkerFactory<Role, Factory, Preparation>
where
    Role: Sync,
    Factory: FnMut(&Role) -> Preparation + Send,
    Preparation: InitialWorkerPreparation,
    Preparation::Worker: Behavior + Send,
    Preparation::Plan: StartupPlan,
    Preparation::Rejection: Send,
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Invoke the factory only when the preparation future is polled."
    )]
    async fn prepare_first(
        &mut self,
        role: &Role,
    ) -> WorkerPreparationStart<Preparation::Worker, Preparation::Plan, Preparation::Rejection, Never>
    {
        match (self.factory)(role).into_submission() {
            Ok(submission) => WorkerPreparationStart::Submitted(submission),
            Err(reason) => WorkerPreparationStart::WorkerRejected(reason),
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Invoke the factory only when the preparation future is polled."
    )]
    async fn prepare_next(
        &mut self,
        role: &Role,
    ) -> Result<WorkerSubmission<Preparation::Worker, Preparation::Plan>, Preparation::Rejection>
    {
        (self.factory)(role).into_submission()
    }
}

/// The first role's preparation can reject the complete source before a
/// worker attempt begins. Later roles have already admitted that source.
#[must_use = "the first worker preparation must settle its source and role"]
pub enum WorkerPreparationStart<Worker, Plan, WorkerRejection, SourceRejection>
where
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    /// The source supplied the requested worker and activation plan.
    Submitted(WorkerSubmission<Worker, Plan>),
    /// The source admitted the request but rejected this role.
    WorkerRejected(WorkerRejection),
    /// The source rejected the complete request before any role was prepared.
    SourceRejected(SourceRejection),
}

/// Concrete application operation for an affine Behavior Actors worker source.
///
/// `WorkerSource` declares the types retained by the pure supervisor or pool.
/// This port performs preparation only when Bombay interprets its emitted
/// `PrepareWorkers` action. The first attempt may reject the source; after a
/// successful first admission, later attempts can reject only their own role.
/// No method is called inside a Behavior transition.
pub trait WorkerPreparationSource<Role, Worker, Plan>: WorkerSource<Role, Worker, Plan>
where
    Role: Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    /// Prepare the first role or reject the entire, still-owned source.
    fn prepare_first(
        &mut self,
        role: &Role,
    ) -> impl Future<
        Output = WorkerPreparationStart<Worker, Plan, Self::WorkerRejection, Self::SourceRejection>,
    > + Send;

    /// Prepare a later role after the source has been admitted.
    fn prepare_next(
        &mut self,
        role: &Role,
    ) -> impl Future<Output = Result<WorkerSubmission<Worker, Plan>, Self::WorkerRejection>> + Send;
}

impl<Role, Worker, Plan> WorkerPreparationSource<Role, Worker, Plan> for Never
where
    Role: Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_first(
        &mut self,
        _: &Role,
    ) -> WorkerPreparationStart<Worker, Plan, Never, Never> {
        match *self {}
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_next(&mut self, _: &Role) -> Result<WorkerSubmission<Worker, Plan>, Never> {
        match *self {}
    }
}

/// Preparation Bombay runs for one `PrepareWorkers` request, given what the
/// issuing actor knew when it asked.
///
/// Every [`WorkerPreparationSource`] prepares from the role alone. A source
/// whose workers need the issuing actor's context implements this port
/// instead, so the public source contract carries no context parameter.
pub(crate) trait PrepareInContext<Role, Worker, Plan, Context>:
    WorkerSource<Role, Worker, Plan>
where
    Role: Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
{
    /// Prepare the first role or reject the entire, still-owned source.
    fn prepare_first_in(
        &mut self,
        role: &Role,
        context: &Context,
    ) -> impl Future<
        Output = WorkerPreparationStart<Worker, Plan, Self::WorkerRejection, Self::SourceRejection>,
    > + Send;

    /// Prepare a later role after the source has been admitted.
    fn prepare_next_in(
        &mut self,
        role: &Role,
        context: &Context,
    ) -> impl Future<Output = Result<WorkerSubmission<Worker, Plan>, Self::WorkerRejection>> + Send;
}

impl<Source, Role, Worker, Plan, Context> PrepareInContext<Role, Worker, Plan, Context> for Source
where
    Source: WorkerPreparationSource<Role, Worker, Plan>,
    Role: Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
    Context: Sync,
{
    fn prepare_first_in(
        &mut self,
        role: &Role,
        _context: &Context,
    ) -> impl Future<
        Output = WorkerPreparationStart<Worker, Plan, Self::WorkerRejection, Self::SourceRejection>,
    > + Send {
        self.prepare_first(role)
    }

    fn prepare_next_in(
        &mut self,
        role: &Role,
        _context: &Context,
    ) -> impl Future<Output = Result<WorkerSubmission<Worker, Plan>, Self::WorkerRejection>> + Send
    {
        self.prepare_next(role)
    }
}

pub(crate) async fn settle_worker_preparation<Source, Role, Worker, Plan, Context>(
    mut request: StartingWorkerPreparation<Source, Role, Worker, Plan, Context>,
) -> WorkerPreparation<Source, Role, Worker, Plan>
where
    Source: PrepareInContext<Role, Worker, Plan, Context>,
    Role: Send + Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
    Context: Send + Sync,
{
    let (source, role, context) = request.source_role_and_context();
    let first = source.prepare_first_in(role, context).await;
    let mut preparation = match first {
        WorkerPreparationStart::Submitted(submission) => request.accept(submission),
        WorkerPreparationStart::WorkerRejected(reason) => {
            return request.reject(reason);
        }
        WorkerPreparationStart::SourceRejected(reason) => {
            return request.reject_source(reason);
        }
    };
    loop {
        preparation = match preparation {
            ControlFlow::Break(prepared) => return prepared,
            ControlFlow::Continue(mut pending) => {
                let (source, role, context) = pending.source_role_and_context();
                match source.prepare_next_in(role, context).await {
                    Ok(submission) => pending.accept(submission),
                    Err(reason) => return pending.reject(reason),
                }
            }
        };
    }
}

#[cfg(test)]
#[path = "../tests/worker_preparation_whitebox/mod.rs"]
mod tests;
