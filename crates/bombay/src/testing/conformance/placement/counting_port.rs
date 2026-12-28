//! An entity runtime port that counts what the placement gate lets through.

use core::convert::Infallible;
use core::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::task::JoinHandle;

use crate::entity::{
    Activated, ActivationId, EntityId, FenceFailure, LocalEntityRuntime, RetirementMode,
};

#[derive(Debug, Default)]
struct ProbeCounters {
    activations: AtomicUsize,
    deliveries: AtomicUsize,
    retirements: AtomicUsize,
}

#[derive(Clone, Default)]
pub(super) struct CountingEntityPort {
    counters: Arc<ProbeCounters>,
}

impl CountingEntityPort {
    pub(super) fn activations(&self) -> usize {
        self.counters.activations.load(Ordering::Acquire)
    }

    pub(super) fn deliveries(&self) -> usize {
        self.counters.deliveries.load(Ordering::Acquire)
    }
}

impl LocalEntityRuntime<String, String> for CountingEntityPort {
    type Origin = ();
    type Endpoint = String;
    type Lease = String;
    type ActivationError = Infallible;
    type Task = JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = Infallible;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        tokio::spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), Self::TaskFailure> {
        task.await
    }

    fn abort(task: &Self::Task) {
        task.abort();
    }

    fn activate(
        &self,
        entity_id: EntityId<String>,
        _activation_id: ActivationId,
    ) -> impl Future<Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>> + Send
    {
        self.counters.activations.fetch_add(1, Ordering::AcqRel);
        let key = entity_id.into_inner();
        ready(Ok(Activated {
            endpoint: key.clone(),
            lease: key,
        }))
    }

    fn activation_failed(
        &self,
        _entity_id: EntityId<String>,
        _activation_id: ActivationId,
        error: Self::ActivationError,
    ) {
        match error {}
    }

    fn deliver(
        &self,
        _endpoint: Self::Endpoint,
        _origin: Self::Origin,
        _command: String,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.counters.deliveries.fetch_add(1, Ordering::AcqRel);
        ready(Ok(()))
    }

    fn fence(
        &self,
        _endpoint: Self::Endpoint,
    ) -> impl Future<Output = Result<(), FenceFailure>> + Send {
        ready(Ok(()))
    }

    fn retire(
        &self,
        _entity_id: &EntityId<String>,
        _activation_id: ActivationId,
        _lease: Self::Lease,
        _retirement: RetirementMode,
    ) -> impl Future<Output = Result<(), Self::RetirementFailure>> + Send {
        self.counters.retirements.fetch_add(1, Ordering::AcqRel);
        ready(Ok(()))
    }
}
