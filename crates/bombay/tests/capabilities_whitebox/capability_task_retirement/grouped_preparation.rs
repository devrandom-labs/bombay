use std::convert::Infallible;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildInputReason, ChildReport, CommittedChild, CreateChild, CreationId, CreationKind,
    CreationSettlement, Creations, CreationsSettled, EndpointAddress, EstablishedActor,
    Interpretation, InterpretationProgress, ItemSettlement, MessageProtocol, Never, NoBirths,
    NoSends, Protocol, SettledItem, Step, User,
};
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyControlAdmission, ProxyOperation, ProxyOutcome,
    StableProxy, WorkerStartResult,
};
use behavior_actors::supervisor::roster::{
    self, EstablishedRoster, FailureReaction, FixedSupervisor, Recovery, RecoveryPolicy, Strategy,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartupLimit,
    WorkerInitializationOutcome, WorkerSource, WorkerSubmission,
};
use behavior_actors::{Activate as _, ChildStopped, Exit};

use crate::worker_preparation::{WorkerPreparationSource, WorkerPreparationStart};

/// The recovery request a fixed supervisor issues, which names its live proxies.
pub(super) type GroupedPreparation = PrepareWorkers<
    PreparationSource,
    WorkerRole,
    ReplacementWorker,
    ImmediateStartup,
    EstablishedRoster<WorkerRole, <ReplacementWorker as Behavior>::Protocol>,
>;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PoolMailAddr(u64);

impl Address for PoolMailAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PoolEndpoint(u64);

pub(super) struct PoolInstalled<B: Behavior>(PoolEndpoint, PhantomData<fn() -> B>);

impl<B: Behavior> Clone for PoolInstalled<B> {
    fn clone(&self) -> Self {
        Self(self.0, PhantomData)
    }
}

impl EndpointAddress for PoolMailAddr {
    type Established<P>
        = PoolEndpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = PoolInstalled<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.0
    }

    fn address<P>(endpoint: &Self::Established<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(endpoint.0)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct WorkerRole(pub(super) Arc<Vec<u8>>);

pub(super) struct ReplacementWorker(pub(super) Arc<Vec<u8>>);

impl BehaviorBase for ReplacementWorker {
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for ReplacementWorker {
    type Protocol = MessageProtocol<PoolMailAddr, Never>;
    type Event = User<PoolMailAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

pub(super) struct PreparationSource {
    pub(super) material: Arc<Vec<u8>>,
    pub(super) first_worker: Option<Arc<Vec<u8>>>,
    pub(super) requested_roles: Vec<Vec<u8>>,
}

impl WorkerSource<WorkerRole, ReplacementWorker, ImmediateStartup> for PreparationSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<WorkerRole, ReplacementWorker, ImmediateStartup>
    for PreparationSource
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Prepare the original worker only when this borrowed operation is polled."
    )]
    async fn prepare_first(
        &mut self,
        role: &WorkerRole,
    ) -> WorkerPreparationStart<ReplacementWorker, ImmediateStartup, Never, Never> {
        self.requested_roles.push(role.0.as_ref().clone());
        let original = self
            .first_worker
            .take()
            .expect("one original replacement worker");
        WorkerPreparationStart::Submitted(WorkerSubmission::immediate(ReplacementWorker(original)))
    }

    async fn prepare_next(
        &mut self,
        role: &WorkerRole,
    ) -> Result<WorkerSubmission<ReplacementWorker, ImmediateStartup>, Never> {
        self.requested_roles.push(role.0.as_ref().clone());
        panic!("later preparation failed while borrowing the source");
    }
}

struct ProxyAdmission {
    actor: Option<EstablishedActor<StableProxy<ReplacementWorker, ImmediateStartup>>>,
    admitted: Option<(
        CreationId,
        ProxyControl<ReplacementWorker, ImmediateStartup>,
    )>,
}

impl ProxyControlAdmission<ReplacementWorker, ImmediateStartup> for ProxyAdmission {
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<ReplacementWorker, ImmediateStartup>,
    ) -> ItemSettlement<
        ProxyControl<ReplacementWorker, ImmediateStartup>,
        EstablishedActor<StableProxy<ReplacementWorker, ImmediateStartup>>,
        ChildInputReason,
        Never,
    > {
        assert!(self.admitted.is_none());
        self.admitted = Some((creation, control));
        ItemSettlement::Accepted(self.actor.take().expect("one original committed proxy"))
    }
}

#[expect(
    clippy::type_complexity,
    reason = "the observation spells the actual supervisor creation and send products without replacing its owning lanes"
)]
fn assert_supervisor_actions(
    actions: &Actions<
        PoolMailAddr,
        Never,
        <FixedSupervisor<
            WorkerRole,
            ReplacementWorker,
            ImmediateStartup,
            PreparationSource,
            Infallible,
            Infallible,
            ExactReplies,
            ExactReplies,
        > as Behavior>::Sends,
        <FixedSupervisor<
            WorkerRole,
            ReplacementWorker,
            ImmediateStartup,
            PreparationSource,
            Infallible,
            Infallible,
            ExactReplies,
            ExactReplies,
        > as Behavior>::Birth,
    >,
    creations: usize,
    observations: &[CreationId],
    operations: usize,
    preparations: usize,
) {
    assert_eq!(actions.creates.len(), creations);
    let actual: Vec<_> = actions
        .sends
        .proxy_observations
        .iter()
        .map(|request| request.child)
        .collect();
    assert_eq!(actual, observations);
    assert_eq!(actions.sends.proxy_operations.len(), operations);
    assert_eq!(actions.sends.worker_preparations.len(), preparations);
    assert!(actions.sends.restart_schedules.is_empty());
    assert_eq!(actions.sends.lifecycle, NoSends);
    assert!(actions.sends.status_replies.as_slice().is_empty());
    assert!(actions.sends.capability_replies.as_slice().is_empty());
    assert!(actions.sends.diagnostics.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
}

#[expect(
    clippy::type_complexity,
    reason = "the observation preserves the actual proxy birth and send associated products"
)]
pub(super) fn assert_proxy_actions(
    actions: &Actions<
        PoolMailAddr,
        Never,
        <StableProxy<ReplacementWorker, ImmediateStartup> as Behavior>::Sends,
        <StableProxy<ReplacementWorker, ImmediateStartup> as Behavior>::Birth,
    >,
    creations: usize,
    observations: &[CreationId],
    initializations: usize,
    activations: usize,
    outcomes: usize,
) {
    assert_eq!(actions.creates.len(), creations);
    let actual: Vec<_> = actions
        .sends
        .worker_observations
        .iter()
        .map(|request| request.child)
        .collect();
    assert_eq!(actual, observations);
    assert_eq!(actions.sends.worker_initializations.len(), initializations);
    assert_eq!(actions.sends.worker_startups.len(), activations);
    assert!(actions.sends.worker_shutdowns.is_empty());
    assert_eq!(actions.sends.worker_deliveries.len(), 0);
    assert_eq!(actions.sends.owner_outcomes.len(), outcomes);
    assert!(actions.sends.diagnostics.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
}

#[expect(
    clippy::too_many_lines,
    reason = "one complete grouped producer trace retains proxy creation, worker commitment, initialization, activation and preparation receipt ownership"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
pub(super) async fn admitted_group(
    source: PreparationSource,
    roles: OrderedRoles<WorkerRole>,
) -> GroupedPreparation {
    let activation = StartupLimit::new(3).expect("three positive activation slots");
    let built = roster::new(
        |role: &WorkerRole| {
            WorkerSubmission::immediate(ReplacementWorker(Arc::new(role.0.as_ref().clone())))
        },
        roles,
        roster::Config {
            startup: activation,
            recovery: Recovery::permanent(
                source,
                RecoveryPolicy {
                    strategy: Strategy::OneForAll,
                    limit: RestartLimit::new(3, Duration::from_secs(60)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("all original declarations prepare"));
    let initialized = built
        .initialize()
        .unwrap_or_else(|_| panic!("pure fixed initialization"));
    let mut supervisor = initialized.behavior;
    let proxy_ids: Vec<_> = initialized
        .actions
        .creates
        .iter()
        .map(CreateChild::id)
        .collect();
    assert_supervisor_actions(&initialized.actions, 3, &proxy_ids, 0, 0);
    let mut proxies = Vec::new();
    let mut committed = Vec::new();
    for (creation, endpoint) in initialized.actions.creates.into_iter().zip([801, 802, 803]) {
        let (id, proxy, kind) = creation.into_parts();
        assert_eq!(kind, CreationKind::Birth);
        let initialized_proxy = proxy
            .initialize()
            .unwrap_or_else(|_| panic!("pure proxy initialization"));
        assert_proxy_actions(&initialized_proxy.actions, 0, &[], 0, 0, 0);
        proxies.push((id, initialized_proxy.behavior));
        let actor = EstablishedActor::issued(PoolInstalled(PoolEndpoint(endpoint), PhantomData));
        committed.push(SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(id, kind, actor)),
        )));
    }
    let dispatched = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            committed.into_iter().collect(),
        )))
        .unwrap_or_else(|_| panic!("actual declared proxy routes commit"));
    assert_supervisor_actions(&dispatched, 0, &[], 3, 0);
    let mut operations = dispatched.sends.proxy_operations.into_items();
    let operation = operations.remove(0);
    let proxy_id = operation.creation();
    let (original_proxy_id, mut proxy) = proxies.remove(0);
    assert_eq!(proxy_id, original_proxy_id);
    let mut admission = ProxyAdmission {
        actor: Some(EstablishedActor::issued(PoolInstalled(
            PoolEndpoint(801),
            PhantomData,
        ))),
        admitted: None,
    };
    let mut operation = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut operation, &mut admission);
    let admitted = match operation {
        Some(InterpretationProgress::Completed(admitted)) => admitted,
        retained => {
            drop(retained);
            panic!("original proxy admission must return its complete settlement");
        }
    };
    let Interpretation::Complete(ItemSettlement::Accepted(receipt)) = admitted else {
        drop(admitted);
        panic!("original proxy admission must be complete and accepted");
    };
    let (admitted_id, control) = admission
        .admitted
        .take()
        .expect("whole original control retained");
    assert_eq!(admitted_id, proxy_id);
    let settled = supervisor
        .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
        .unwrap_or_else(|_| panic!("actual proxy receipt accepted"));
    assert_supervisor_actions(&settled, 0, &[], 0, 0);
    let creating = proxy
        .on(control)
        .unwrap_or_else(|_| panic!("original initial worker control"));
    let worker_ids: Vec<_> = creating.creates.iter().map(CreateChild::id).collect();
    assert_proxy_actions(&creating, 1, &worker_ids, 0, 0, 0);
    let mut births = creating.creates.into_iter();
    let creation = births.next().expect("one exact original worker birth");
    let extra = births.next();
    assert!(extra.is_none());
    let (worker_id, worker, kind) = creation.into_parts();
    assert_eq!(kind, CreationKind::Birth);
    let original_worker = worker
        .initialize()
        .unwrap_or_else(|_| panic!("pure worker initialization"));
    assert_eq!(original_worker.behavior.base().0.as_slice(), &[10]);
    assert!(original_worker.actions.creates.is_empty());
    assert_eq!(original_worker.actions.sends.inner, NoSends);
    assert_eq!(original_worker.actions.sends.owned, NoSends);
    assert!(matches!(original_worker.actions.become_, Step::Continue));
    let worker_commit = CreationsSettled::new(CreationSettlement::Settled(Creations::one(
        SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
            CommittedChild::new(
                worker_id,
                kind,
                EstablishedActor::issued(PoolInstalled(PoolEndpoint(990), PhantomData)),
            ),
        ))),
    )));
    let initializing = proxy
        .on(worker_commit)
        .unwrap_or_else(|_| panic!("actual worker route commits"));
    assert_proxy_actions(&initializing, 0, &[], 1, 0, 0);
    let mut initializations = initializing.sends.worker_initializations.into_requests();
    let initialization = initializations
        .pop()
        .expect("one exact initialization observation");
    assert!(initializations.is_empty());
    let activating = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|_| panic!("actual initialization correlated"));
    assert_proxy_actions(&activating, 0, &[], 0, 1, 0);
    let mut activations = activating.sends.worker_startups.into_requests();
    let activation = activations.pop().expect("one activation permit");
    assert!(activations.is_empty());
    let starting = proxy
        .on(activation.started())
        .unwrap_or_else(|_| panic!("exact activation start"));
    assert_proxy_actions(&starting, 0, &[], 0, 0, 0);
    let ready = activation.start(Instant::now).await;
    let reporting = proxy
        .on(ready)
        .unwrap_or_else(|_| panic!("actual immediate readiness"));
    assert_proxy_actions(&reporting, 0, &[], 0, 0, 1);
    let mut reports = reporting.sends.owner_outcomes.into_requests();
    let outcome = reports
        .pop()
        .expect("one whole original readiness report")
        .into_inner();
    assert!(reports.is_empty());
    let attempt = match &outcome {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt, readiness },
                },
        } => {
            assert_eq!(*readiness, ());
            assert_eq!(attempt.creation(), worker_id);
            attempt.clone()
        }
        ProxyOutcome::Initial { .. }
        | ProxyOutcome::Replacement { .. }
        | ProxyOutcome::WorkerStopped { .. }
        | ProxyOutcome::Unavailable { .. } => {
            panic!("complete initial Ready outcome required")
        }
    };
    let roster_ready = supervisor
        .on(ChildReport::new(proxy_id, outcome, Instant::now()))
        .unwrap_or_else(|_| panic!("actual roster readiness"));
    assert_supervisor_actions(&roster_ready, 0, &[], 0, 0);
    let stopped = ChildStopped::new(attempt.creation(), Ok(Exit::Normal), Instant::now());
    let preparing = supervisor
        .on(ChildReport::new(
            proxy_id,
            ProxyOutcome::WorkerStopped {
                worker: attempt,
                stopped,
            },
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("OneForAll selects all declared roles"));
    assert_supervisor_actions(&preparing, 0, &[], 0, 1);
    let mut requests = preparing.sends.worker_preparations.into_items();
    let request = requests.pop().expect("one actual grouped producer request");
    assert!(requests.is_empty());
    // These pure declarations and unattempted proxy requests are explicitly discharged.
    // No actor task was installed by this pure producer controller.
    drop(supervisor);
    drop(operations);
    drop(proxies);
    drop(proxy);
    drop(original_worker.behavior);
    request
}
