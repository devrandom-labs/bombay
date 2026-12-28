//! `FAIL-02` exact-incarnation revocation witnesses over the native Bombay runtime.

use core::future::{Future, poll_fn};
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use behavior::{Actions, BehaviorActed, MessageProtocol, Never};
use behavior_actors::StopOnShutdown;
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc as started_channel};
use tokio::task::JoinError;
use tokio::time::timeout;

use super::super::{
    Activated, EntityRuntime, FenceFailure, LocalEntityRuntime, Revocation, revocation,
};
use super::Balances;
use crate::ActorRetirementReport;
use crate::MailboxCapacity;
use crate::actors::ActorExt;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::bombay::{BombayEntityRuntime, bombay_entity_runtime};
use crate::entity::family::EntityMetricState;
use crate::entity::{
    ActivationId, DirectoryConfig, DrainFailure, DrainStage, EntityCapacity, EntityDefinition,
    EntityId, EntityShutdown, LifecycleEdge, LifecyclePhase, RetirementMode, TransitionEvidence,
};
use crate::interface::ActorInterface;
use crate::topology::AppSpaces;

struct RetiredActivation {
    activation: ActivationId,
    outcome: Result<(), JoinError>,
}

struct Backlog {
    started: started_channel::Sender<u64>,
    gate: Option<mpsc::Receiver<()>>,
}

#[crate::actor]
impl Backlog {
    fn receive(&mut self, command: u64) -> BehaviorActed<Self> {
        self.started
            .try_send(command)
            .expect("the test bounds the started channel above every command");
        if let Some(gate) = self.gate.take() {
            gate.recv()
                .expect("the test releases the in-flight command");
        }
        Ok(Actions::cont())
    }
}

struct BacklogFamily {
    started: started_channel::Sender<u64>,
    gate: Mutex<Option<mpsc::Receiver<()>>>,
    retired: Mutex<Vec<RetiredActivation>>,
    forced: Mutex<Vec<DrainFailure>>,
}

impl EntityDefinition for BacklogFamily {
    type Id = u64;
    type Behavior = StopOnShutdown<Backlog>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the actual hydration port is cold until polled"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        let gate = self
            .gate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Ok(Backlog {
            started: self.started.clone(),
            gate,
        }
        .stop_on_shutdown())
    }

    fn forced_retirement(
        &self,
        _id: &EntityId<u64>,
        _activation: ActivationId,
        failure: DrainFailure,
    ) {
        self.forced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(failure);
    }

    fn retired(
        &self,
        _id: &EntityId<u64>,
        activation: ActivationId,
        joined: Result<(), JoinError>,
        _report: ActorRetirementReport,
    ) {
        self.retired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(RetiredActivation {
                activation,
                outcome: joined,
            });
    }
}

type BacklogRuntime = BombayEntityRuntime<BacklogFamily>;

/// Signals once the native retirement has requested actor shutdown, which
/// `BombayEntityRuntime::retire` does synchronously before its first await.
struct ShutdownWitness {
    native: BacklogRuntime,
    requested: Arc<Notify>,
}

impl LocalEntityRuntime<u64, u64> for ShutdownWitness {
    type Origin = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::Origin;
    type Endpoint = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::Endpoint;
    type Lease = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::Lease;
    type ActivationError = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::ActivationError;
    type Task = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::Task;
    type TaskFailure = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::TaskFailure;
    type RetirementFailure = <BacklogRuntime as LocalEntityRuntime<u64, u64>>::RetirementFailure;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        self.native.spawn(task)
    }
    fn join(task: &mut Self::Task) -> impl Future<Output = Result<(), Self::TaskFailure>> + Send {
        BacklogRuntime::join(task)
    }
    fn abort(task: &Self::Task) {
        BacklogRuntime::abort(task);
    }
    fn activate(
        &self,
        id: EntityId<u64>,
        activation: ActivationId,
    ) -> impl Future<Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>> + Send
    {
        self.native.activate(id, activation)
    }
    fn activation_failed(
        &self,
        id: EntityId<u64>,
        activation: ActivationId,
        failure: Self::ActivationError,
    ) {
        self.native.activation_failed(id, activation, failure);
    }
    fn deliver(
        &self,
        endpoint: Self::Endpoint,
        origin: Self::Origin,
        command: u64,
    ) -> impl Future<Output = Result<(), u64>> + Send {
        self.native.deliver(endpoint, origin, command)
    }
    fn fence(
        &self,
        endpoint: Self::Endpoint,
    ) -> impl Future<Output = Result<(), FenceFailure>> + Send {
        self.native.fence(endpoint)
    }
    async fn retire(
        &self,
        id: &EntityId<u64>,
        activation: ActivationId,
        lease: Self::Lease,
        mode: RetirementMode,
    ) -> Result<(), Self::RetirementFailure> {
        let mut retiring = pin!(self.native.retire(id, activation, lease, mode));
        let first = poll_fn(|cx| Poll::Ready(retiring.as_mut().poll(cx))).await;
        self.requested.notify_one();
        match first {
            Poll::Ready(retired) => retired,
            Poll::Pending => retiring.await,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoked_incarnation_never_starts_its_queued_backlog() {
    const QUEUED: u64 = 3;
    let addresses = ApplicationAddresses::new();
    let caller = ActorInterface::new((), addresses.clone(), MailboxCapacity::default())
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the actual external origin is established");
    let (started_tx, mut started) = started_channel::channel(8);
    let (release, gate) = mpsc::sync_channel(1);
    let requested = Arc::new(Notify::new());
    let family = Arc::new(BacklogFamily {
        started: started_tx,
        gate: Mutex::new(Some(gate)),
        retired: Mutex::new(Vec::new()),
        forced: Mutex::new(Vec::new()),
    });
    let native = bombay_entity_runtime(
        Arc::clone(&family),
        Arc::new(AppSpaces::default()),
        addresses,
        EntityCapacity::new(
            NonZeroUsize::new(1).expect("one"),
            NonZeroUsize::new(2).expect("two"),
        )
        .expect("valid entity capacity"),
        Arc::new(EntityMetricState::default()),
        Handle::current(),
        MailboxCapacity::default(),
    );
    let runtime = EntityRuntime::new(
        DirectoryConfig::default(),
        ShutdownWitness {
            native,
            requested: Arc::clone(&requested),
        },
    );
    let id = EntityId::new(11);
    let admitted = runtime.admit(caller.address().into(), id, 0).await;
    assert!(matches!(admitted, Ok(())));
    let first_started = started.recv().await;
    assert_eq!(first_started, Some(0), "command 0 is in flight");
    for command in 1..=QUEUED {
        let admitted = runtime.admit(caller.address().into(), id, command).await;
        assert!(matches!(admitted, Ok(())));
    }
    // A caller learns of its admission before the delivery task resolves the
    // reservation, and the expected drain stage needs every one resolved.
    runtime.inner.tasks.wait_idle().await;
    let activation = runtime
        .inner
        .directory
        .current_activation(&id)
        .expect("the incarnation is active");

    let revocation = runtime.runtime().revoke_activation(&id, activation);

    assert_eq!(revocation, Revocation::Begun);
    // A graceful drain never retires while command 0 blocks its fence, so the
    // bounded wait lets that defect complete and fail the backlog assertion.
    let shutdown_requested = timeout(Duration::from_secs(2), requested.notified())
        .await
        .is_ok();
    release.send(()).expect("command 0 still awaits release");
    runtime.inner.tasks.wait_idle().await;

    let retired = family
        .retired
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|retired| (retired.activation, retired.outcome.is_ok()))
        .collect::<Vec<_>>();
    assert_eq!(retired, vec![(activation, true)], "retirement completed");
    let mut observed = Vec::new();
    while let Ok(command) = started.try_recv() {
        observed.push(command);
    }
    assert_eq!(observed, Vec::<u64>::new(), "no queued command started");
    assert!(
        shutdown_requested,
        "shutdown was requested while command 0 was in flight"
    );
    assert_eq!(
        *family.forced.lock().unwrap_or_else(PoisonError::into_inner),
        vec![DrainFailure {
            stage: DrainStage::FenceEnqueue,
            outstanding_reservations: 0,
        }]
    );
    let revocation = runtime.runtime().revoke_activation(&id, activation);
    assert_eq!(revocation, Revocation::Gone);
}

#[tokio::test(flavor = "current_thread")]
async fn revocation_names_only_the_requested_incarnation() {
    let addresses = ApplicationAddresses::new();
    let caller = ActorInterface::new((), addresses.clone(), MailboxCapacity::default())
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the actual external origin is established");
    let records = Arc::new(Balances::default());
    let native = bombay_entity_runtime(
        Arc::clone(&records),
        Arc::new(AppSpaces::default()),
        addresses,
        EntityCapacity::new(
            NonZeroUsize::new(1).expect("one"),
            NonZeroUsize::new(2).expect("two"),
        )
        .expect("valid entity capacity"),
        Arc::new(EntityMetricState::default()),
        Handle::current(),
        MailboxCapacity::default(),
    );
    let runtime = EntityRuntime::new(DirectoryConfig::default(), native);
    let id = EntityId::new(5);
    let admitted = runtime.admit(caller.address().into(), id, 1).await;
    assert!(matches!(admitted, Ok(())));
    let current = runtime
        .inner
        .directory
        .current_activation(&id)
        .expect("the incarnation is active");
    let stale = ActivationId::new(NonZeroU64::MAX);
    assert_ne!(current, stale);
    let inner = runtime.runtime();
    let revocation = inner.revoke_activation(&id, stale);
    assert_eq!(revocation, Revocation::Gone);
    let revocation = inner.drain_activation(&id, stale);
    assert_eq!(revocation, Revocation::Gone);
    let revocation = inner.drain_activation(&id, current);
    assert_eq!(revocation, Revocation::Begun);
    let revocation = inner.drain_activation(&id, current);
    assert_eq!(revocation, Revocation::AlreadyRetiring);
    let revocation = inner.revoke_activation(&id, stale);
    assert_eq!(revocation, Revocation::Gone);
    let shutdown = runtime.shutdown().await;
    assert!(matches!(shutdown, EntityShutdown::Settled { .. }));
    let revocation = runtime.runtime().revoke_activation(&id, current);
    assert_eq!(revocation, Revocation::ShuttingDown);
    let revocation = runtime.runtime().drain_activation(&id, current);
    assert_eq!(revocation, Revocation::ShuttingDown);
}

#[test]
fn revocation_reports_activating_and_retiring_only_for_the_requested_incarnation() {
    let requested = ActivationId::new(NonZeroU64::MIN);
    let replacement = ActivationId::new(NonZeroU64::MAX);
    let phases = [
        LifecyclePhase::Inactive,
        LifecyclePhase::Activating,
        LifecyclePhase::Active,
        LifecyclePhase::Draining,
        LifecyclePhase::Retiring,
    ];
    for phase in phases {
        for installed in [None, Some(replacement)] {
            assert_eq!(
                revocation(TransitionEvidence::Ignored, phase, installed, requested),
                Revocation::Gone,
                "{phase:?} installed {installed:?}"
            );
        }
    }
    let exact = phases.map(|phase| {
        revocation(
            TransitionEvidence::Ignored,
            phase,
            Some(requested),
            requested,
        )
    });
    assert_eq!(
        exact,
        [
            Revocation::Gone,
            Revocation::Activating,
            Revocation::Gone,
            Revocation::AlreadyRetiring,
            Revocation::AlreadyRetiring,
        ]
    );
    for edge in [LifecycleEdge::BeginDrain, LifecycleEdge::Revoke] {
        assert_eq!(
            revocation(
                TransitionEvidence::Traversed(edge),
                LifecyclePhase::Retiring,
                Some(requested),
                requested,
            ),
            Revocation::Begun
        );
    }
}
