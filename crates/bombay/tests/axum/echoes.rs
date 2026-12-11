use bombay::behavior::MessageProtocol;
use bombay::entity::{ActivationId, AdmissionFailure, DrainFailure, EntityId};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicUsize, Ordering},
};
use tokio::task::JoinError;

pub(super) type Reply = MessageProtocol<MailAddr, u64>;

pub(super) struct Echo {
    id: u64,
    counts: Arc<EchoCounts>,
}

#[bombay::actor(sends = pub(super) { replies: Vec<EstablishedDelivery<Reply>> })]
impl Echo {
    fn receive(&mut self, to: EstablishedRecipient<Reply>) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(EstablishedDelivery::new(to, self.id)))
    }
}

impl Drop for Echo {
    fn drop(&mut self) {
        self.counts
            .destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.id);
    }
}

#[derive(Default)]
pub(super) struct EchoCounts {
    pub(super) retired: AtomicUsize,
    pub(super) dropped: AtomicUsize,
    /// The identity each echo held when the runtime destroyed it.
    pub(super) destroyed: Mutex<Vec<u64>>,
}

pub(super) struct Echoes {
    counts: Arc<EchoCounts>,
}

impl Echoes {
    pub(super) fn new(counts: &Arc<EchoCounts>) -> Self {
        Self {
            counts: Arc::clone(counts),
        }
    }
}

impl Drop for Echoes {
    fn drop(&mut self) {
        self.counts.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl EntityDefinition for Echoes {
    type Id = u64;
    type Behavior = StopOnShutdown<Echo>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "hydration work begins when the native port polls its future"
    )]
    async fn hydrate(&self, id: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Echo {
            id: *id.get(),
            counts: Arc::clone(&self.counts),
        }
        .stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<u64>,
        _: ActivationId,
        _: EntityActivationError<Never, Self::Behavior>,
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
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        joined.expect("the echo task joins");
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
        // The runtime destroys the echo before it reports the retirement.
        let destroyed = self
            .counts
            .destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(destroyed, [*id.get()]);
        self.counts.retired.fetch_add(1, Ordering::SeqCst);
    }
}
