//! The capability a durable incarnation uses to register jobs with its family.

use core::hash::Hash;
use std::sync::{Arc, PoisonError};

use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle};

use super::super::task_group::DurableJobs;
use super::super::{ActivationId, EntityId, LifecycleEdge, LifecyclePhase, TransitionEvidence};
use super::{EntityAdmission, LocalEntityRuntime, Revocation, Runtime};

pub(in crate::entity) type FamilyJobs = DurableJobs<JoinHandle<()>, JoinError>;

/// Asks the family to drain the activation that holds it.
///
/// The activation names none of its family's types, so a task of the family that
/// knows them answers. It ends when the activation drops this request.
pub(in crate::entity) struct DrainRequest(mpsc::Sender<oneshot::Sender<()>>);

impl DrainRequest {
    /// Return once the family no longer admits commands to this activation, or
    /// once it stopped answering.
    pub(in crate::entity) async fn settled(&self) {
        let (settle, settled) = oneshot::channel();
        if self.0.send(settle).await.is_ok() {
            // A family that ended without answering admits nothing either.
            let _settled = settled.await;
        }
    }
}

pub(in crate::entity) struct DurableWorkBinding {
    pub(in crate::entity) jobs: Arc<FamilyJobs>,
    pub(in crate::entity) drain: DrainRequest,
}

pub(in crate::entity) trait DurableFamilyControl<Id>: Send + Sync {
    fn bind_work(
        self: Arc<Self>,
        id: EntityId<Id>,
        activation: ActivationId,
    ) -> Option<DurableWorkBinding>;
}

impl<Id, Command, Port> DurableFamilyControl<Id> for Runtime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command, Task = JoinHandle<()>, TaskFailure = JoinError>,
{
    fn bind_work(
        self: Arc<Self>,
        id: EntityId<Id>,
        activation: ActivationId,
    ) -> Option<DurableWorkBinding> {
        if self.directory.current_activation(&id) != Some(activation) {
            return None;
        }
        let jobs = self.tasks.durable_jobs()?;
        let weak = Arc::downgrade(&self);
        let (request, mut requests) = mpsc::channel::<oneshot::Sender<()>>(1);
        // Detached: it owns no family state and ends with the activation's request.
        drop(self.port.spawn(async move {
            while let Some(settle) = requests.recv().await {
                if let Some(runtime) = weak.upgrade() {
                    // The writer's drain request reports nothing; every outcome is settled by the lifecycle.
                    match runtime.drain_activation(&id, activation) {
                        Revocation::Begun
                        | Revocation::AlreadyRetiring
                        | Revocation::Activating
                        | Revocation::Gone
                        | Revocation::ShuttingDown => {}
                    }
                }
                // The writer may have retired while it waited.
                let _unwaited = settle.send(());
            }
        }));
        Some(DurableWorkBinding {
            jobs,
            drain: DrainRequest(request),
        })
    }
}

impl<Id, Command, Port> Runtime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Stop admitting commands to the exact incarnation and let its accepted work drain.
    pub(super) fn drain_activation(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Revocation {
        let admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Revocation::ShuttingDown;
        }
        let decision = self.directory.begin_drain(id, activation);
        let revocation = revocation(
            decision.evidence,
            decision.phase,
            decision.activation_id,
            activation,
        );
        self.interpret(decision);
        revocation
    }
}

/// Classify one installed drain decision for the exact `requested` incarnation.
///
/// `Activating` and `AlreadyRetiring` name the requested incarnation only; a
/// replacement installed under another activation reads as `Gone`.
pub(super) fn revocation(
    evidence: TransitionEvidence,
    phase: LifecyclePhase,
    installed: Option<ActivationId>,
    requested: ActivationId,
) -> Revocation {
    if let TransitionEvidence::Traversed(LifecycleEdge::BeginDrain | LifecycleEdge::Revoke) =
        evidence
    {
        return Revocation::Begun;
    }
    if installed != Some(requested) {
        return Revocation::Gone;
    }
    match phase {
        LifecyclePhase::Activating => Revocation::Activating,
        LifecyclePhase::Draining | LifecyclePhase::Retiring => Revocation::AlreadyRetiring,
        LifecyclePhase::Inactive | LifecyclePhase::Active => Revocation::Gone,
    }
}
