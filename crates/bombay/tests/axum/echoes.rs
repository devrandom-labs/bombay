use bombay::behavior::{Behavior, BehaviorBase, MessageProtocol};
use bombay::entity::{
    ActivationId, AdmissionFailure, DrainFailure, EntityActivationError, EntityDefinition,
    EntityId, EntityRetirement,
};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ActorRetirementReport, Hosts, RetirementAssessment};
use std::future::{Future, ready};
use std::marker::PhantomData;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub(super) type Reply = MessageProtocol<MailAddr, u64>;
pub(super) type EchoProtocol = <Echo as Behavior>::Protocol;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct EchoRole;

pub(super) struct Echo(u64);

#[bombay::actor(sends = pub(super) { replies: Vec<EstablishedDelivery<Reply>> })]
impl Echo {
    fn receive(&mut self, to: EstablishedRecipient<Reply>) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(EstablishedDelivery::new(to, self.0)))
    }
}

#[derive(Default)]
pub(super) struct EchoCounts {
    pub(super) retired: AtomicUsize,
    pub(super) dropped: AtomicUsize,
}

pub(super) struct Echoes<Spaces> {
    pub(super) counts: Arc<EchoCounts>,
    spaces: PhantomData<fn() -> Spaces>,
}

impl<Spaces> Echoes<Spaces> {
    pub(super) fn new(counts: &Arc<EchoCounts>) -> Self {
        Self {
            counts: Arc::clone(counts),
            spaces: PhantomData,
        }
    }
}

impl<Spaces> Drop for Echoes<Spaces> {
    fn drop(&mut self) {
        self.counts.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

impl<Spaces> EntityDefinition for Echoes<Spaces>
where
    Spaces: Hosts<EchoProtocol> + Send + Sync + 'static,
{
    type Id = u64;
    type Behavior = StopOnShutdown<Echo>;
    type Hosts = Spaces;
    type HydrationError = Never;
    type Terminal = Never;

    fn hydrate(
        &self,
        id: EntityId<u64>,
    ) -> impl Future<Output = Result<Self::Behavior, Never>> + Send {
        ready(Ok(Echo(*id.get()).stop_on_shutdown()))
    }

    fn activation_failed(
        &self,
        _: EntityId<u64>,
        _: ActivationId,
        _: EntityActivationError<Never, Self::Behavior, Never>,
    ) {
        panic!("the test echo starts");
    }

    fn admission_refused(
        &self,
        _: EntityId<u64>,
        _: AdmissionFailure<EstablishedRecipient<Reply>>,
    ) {
        panic!("the test echo accepts its reply request");
    }

    fn forced_retirement(&self, _: &EntityId<u64>, _: ActivationId, _: DrainFailure) {
        panic!("the test echo retires cooperatively");
    }

    fn retired(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        retirement: EntityRetirement<Self>,
        report: ActorRetirementReport,
    ) {
        let retirement = retirement.expect("the echo task joins");
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
        let actor = retirement
            .behavior()
            .expect("the original echo is returned");
        assert_eq!(actor.base().0, *id.get());
        self.counts.retired.fetch_add(1, Ordering::Relaxed);
    }
}
