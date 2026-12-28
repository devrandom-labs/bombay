use core::marker::PhantomData;
use std::panic::panic_any;
use std::sync::Arc;
use std::time::Instant;

use crate::local::execution::ActivationTasks;
use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    CommittedChild, CreateChild, CreationId, CreationKind, CreationSettlement, Creations,
    CreationsSettled, EndpointAddress, EstablishedActor, InterpretEstablished, ItemSettlement,
    MessageProtocol, Never, NoBirths, NoSends, Protocol, SettledItem, Step, User,
};
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyOutcome, StableProxy, WorkerStartResult,
};
use behavior_actors::worker::{
    StartupPlan, WorkerInitializationOutcome, WorkerInitializationReport, WorkerStartup,
};
use behavior_actors::{Activate as _, Active};
use communication::{Config, ControlClosed, Mailbox, mailbox_channel};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ActivationMailAddr(u64);

impl Address for ActivationMailAddr {
    type Nonce = u64;
}

#[derive(Clone)]
pub(super) struct ActivationEndpoint(pub(super) Arc<Vec<u8>>);

impl InterpretEstablished<MessageProtocol<ActivationMailAddr, Never>> for ActivationEndpoint {
    type Output = ();

    fn interpret_established(&mut self, endpoint: ActivationEndpoint) {
        *self = endpoint;
    }
}

pub(super) struct ActivationInstalled<B: Behavior>(ActivationEndpoint, PhantomData<fn() -> B>);

impl<B: Behavior> Clone for ActivationInstalled<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone(), PhantomData)
    }
}

impl EndpointAddress for ActivationMailAddr {
    type Established<P>
        = ActivationEndpoint
    where
        P: Protocol<Addr = Self>;
    type Installed<B>
        = ActivationInstalled<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.0.clone()
    }

    fn address<P>(_: &Self::Established<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(0)
    }
}

pub(super) struct ActivationWorker;

impl BehaviorBase for ActivationWorker {
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for ActivationWorker {
    type Protocol = MessageProtocol<ActivationMailAddr, Never>;
    type Event = User<ActivationMailAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

pub(super) enum ActivationWork {
    Ready,
    Panicked(Arc<Vec<u8>>),
}

impl StartupPlan for ActivationWork {
    type Ready = ();
    type Rejection = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Keep the original selected plan and its native panic cold until the future is polled."
    )]
    async fn start(self) -> Result<(), Never> {
        match self {
            Self::Ready => Ok(()),
            Self::Panicked(original) => panic_any(original),
        }
    }
}

#[expect(
    clippy::type_complexity,
    reason = "observe the existing proxy's complete concrete birth and seven named send lanes"
)]
pub(super) fn assert_proxy_actions(
    actions: &Actions<
        ActivationMailAddr,
        Never,
        <StableProxy<ActivationWorker, ActivationWork> as Behavior>::Sends,
        <StableProxy<ActivationWorker, ActivationWork> as Behavior>::Birth,
    >,
    births: usize,
    observation: &[CreationId],
    initialization: usize,
    activation: usize,
    reports: usize,
) {
    assert_eq!(actions.creates.len(), births);
    let actual: Vec<_> = actions
        .sends
        .worker_observations
        .iter()
        .map(|request| request.child)
        .collect();
    assert_eq!(actual, observation);
    assert_eq!(actions.sends.worker_initializations.len(), initialization);
    assert_eq!(actions.sends.worker_startups.len(), activation);
    assert_eq!(actions.sends.worker_shutdowns.len(), 0);
    assert_eq!(actions.sends.worker_deliveries.len(), 0);
    assert_eq!(actions.sends.owner_outcomes.len(), reports);
    assert_eq!(actions.sends.diagnostics.len(), 0);
    assert!(matches!(actions.become_, Step::Continue));
}

pub(super) fn initialize_activation(
    original_endpoint: Arc<Vec<u8>>,
    plan: ActivationWork,
) -> (
    Active<StableProxy<ActivationWorker, ActivationWork>>,
    WorkerInitializationReport<ActivationWorker, ActivationWork>,
    CreationId,
) {
    let proxy = StableProxy::<ActivationWorker, ActivationWork>::new();
    let initialized = proxy
        .initialize()
        .unwrap_or_else(|_| panic!("pure proxy initialization"));
    assert_proxy_actions(&initialized.actions, 0, &[], 0, 0, 0);
    let mut proxy = initialized.behavior;
    let creating = proxy
        .on(ProxyControl::start_with(ActivationWorker, plan))
        .unwrap_or_else(|_| panic!("original worker start is admitted"));
    let ids: Vec<_> = creating.creates.iter().map(CreateChild::id).collect();
    assert_proxy_actions(&creating, 1, &ids, 0, 0, 0);
    let mut births = creating.creates.into_iter();
    let birth = births.next().expect("one original worker birth");
    let extra = births.next();
    assert!(extra.is_none());
    let (id, worker, kind) = birth.into_parts();
    assert_eq!(kind, CreationKind::Birth);
    let initialized_worker = worker
        .initialize()
        .unwrap_or_else(|_| panic!("pure worker initialization"));
    assert_eq!(initialized_worker.actions.creates.len(), 0);
    assert_eq!(initialized_worker.actions.sends.owned, NoSends);
    assert_eq!(initialized_worker.actions.sends.inner, NoSends);
    assert!(matches!(initialized_worker.actions.become_, Step::Continue));
    let established = EstablishedActor::issued(ActivationInstalled(
        ActivationEndpoint(original_endpoint),
        PhantomData,
    ));
    let committed = CreationsSettled::new(CreationSettlement::Settled(Creations::one(
        SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
            CommittedChild::new(id, kind, established),
        ))),
    )));
    let initializing = proxy
        .on(committed)
        .unwrap_or_else(|_| panic!("original worker binding commits"));
    assert_proxy_actions(&initializing, 0, &[], 1, 0, 0);
    let mut requests = initializing.sends.worker_initializations.into_requests();
    let request = requests.pop().expect("one original initialization request");
    assert_eq!(requests.len(), 0);
    assert_eq!(request.worker().creation(), id);
    let report = request.resolve(WorkerInitializationOutcome::ReadyForStartup);
    (proxy, report, id)
}

#[tokio::test]
async fn ordinary_public_activation_returns_original_ready_policy() {
    let endpoint = Arc::new(vec![107, 109]);
    let endpoint_original = Arc::downgrade(&endpoint);
    let (mut proxy, report, id) = initialize_activation(endpoint, ActivationWork::Ready);
    let activating = proxy
        .on(report)
        .unwrap_or_else(|_| panic!("original initialization correlation is accepted"));
    assert_proxy_actions(&activating, 0, &[], 0, 1, 0);
    let mut requests = activating.sends.worker_startups.into_requests();
    let request = requests.pop().expect("one original StartWorker");
    assert_eq!(requests.len(), 0);
    let worker = request.worker();
    let started = proxy
        .on(request.started())
        .unwrap_or_else(|_| panic!("actual private activation grant is accepted"));
    assert_proxy_actions(&started, 0, &[], 0, 0, 0);
    let Mailbox {
        control,
        owner,
        actor_ref: mailbox,
        consumer: receiver,
    } = mailbox_channel::<
        WorkerStartup<ActivationWorker, ActivationWork>,
        User<ActivationMailAddr, Never>,
    >(Config::new(2));
    drop(receiver);
    let mut tasks = ActivationTasks::new();
    tasks.spawn(async move {
        control
            .send(request.start(Instant::now).await)
            .map_err(|ControlClosed(event)| event)
    });
    let (mut closed, failures) = tasks.settle().await;
    assert_eq!(closed.len(), 1);
    assert_eq!(failures.len(), 0);
    let returned = closed
        .pop()
        .expect("the actual closed lane returns original Ready input");
    assert_eq!(returned.worker(), worker);
    assert_eq!(worker.creation(), id);
    let reported = proxy
        .on(returned)
        .unwrap_or_else(|_| panic!("the actual private grant admits its original Ready input"));
    assert_proxy_actions(&reported, 0, &[], 0, 0, 1);
    let mut reports = reported.sends.owner_outcomes.into_requests();
    let outcome = reports
        .pop()
        .expect("one complete original readiness report")
        .into_inner();
    assert_eq!(reports.len(), 0);
    match &outcome {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt, readiness },
                },
        } => {
            assert_eq!(*readiness, ());
            assert_eq!(attempt.to_owned(), worker);
            assert_eq!(attempt.creation(), id);
        }
        ProxyOutcome::Initial { .. }
        | ProxyOutcome::Replacement { .. }
        | ProxyOutcome::WorkerStopped { .. }
        | ProxyOutcome::Unavailable { .. } => {
            panic!("complete original Ready outcome required")
        }
    }
    drop((outcome, reports, proxy, closed, failures, owner, mailbox));
    let released = endpoint_original.strong_count();
    assert_eq!(released, 0);
}
