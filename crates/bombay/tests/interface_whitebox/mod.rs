mod installed_shutdown_contract;
use crate::actors::ActorExt;
use behavior::{AllocationRejection, MessageProtocol, Never};
use behavior_actors::StopOnShutdown;
use bombay::ClientTargetError;
use core::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use tokio::task::JoinError;

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::App;
use crate::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityActivationError,
    EntityCapacity, EntityDefinition, EntityId, EntityShutdown,
};
use crate::interface::{ActorInterface, ExternalActorError};
use crate::{
    ActorFailureAssessment, ActorRetirementReport, MailboxCapacity, RetirementAssessment,
    ShutdownLedger,
};

pub(crate) enum AccountReport {
    ActivationFailed(
        EntityId<Box<[u64]>>,
        ActivationId,
        EntityActivationError<Never, StopOnShutdown<ShutdownLedger>>,
    ),
    AdmissionRefused(EntityId<Box<[u64]>>, AdmissionFailure<Vec<u64>>),
    ForcedRetirement(EntityId<Box<[u64]>>, ActivationId, DrainFailure),
    Retired(
        EntityId<Box<[u64]>>,
        ActivationId,
        Result<(), JoinError>,
        ActorRetirementReport,
    ),
}

pub(crate) struct Accounts {
    pub(crate) reports: Arc<Mutex<Vec<AccountReport>>>,
}

impl EntityDefinition for Accounts {
    type Id = Box<[u64]>;
    type Behavior = StopOnShutdown<ShutdownLedger>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "hydration transfers domain identity only when its native future is polled"
    )]
    async fn hydrate(&self, id: EntityId<Self::Id>) -> Result<Self::Behavior, Never> {
        Ok(ShutdownLedger {
            entries: id.into_inner().into_vec(),
            received: Vec::new(),
        }
        .stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        id: EntityId<Self::Id>,
        activation: ActivationId,
        failure: EntityActivationError<Never, Self::Behavior>,
    ) {
        self.reports
            .lock()
            .expect("account report custody")
            .push(AccountReport::ActivationFailed(id, activation, failure));
    }

    fn admission_refused(&self, id: EntityId<Self::Id>, failure: AdmissionFailure<Vec<u64>>) {
        self.reports
            .lock()
            .expect("account report custody")
            .push(AccountReport::AdmissionRefused(id, failure));
    }

    fn forced_retirement(
        &self,
        id: &EntityId<Self::Id>,
        activation: ActivationId,
        failure: DrainFailure,
    ) {
        self.reports
            .lock()
            .expect("account report custody")
            .push(AccountReport::ForcedRetirement(
                id.clone(),
                activation,
                failure,
            ));
    }

    fn retired(
        &self,
        id: &EntityId<Self::Id>,
        activation: ActivationId,
        joined: Result<(), JoinError>,
        retirement_report: ActorRetirementReport,
    ) {
        self.reports
            .lock()
            .expect("account report custody")
            .push(AccountReport::Retired(
                id.clone(),
                activation,
                joined,
                retirement_report,
            ));
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one trace keeps the refused target, the retried call and the family retirement evidence together"
)]
async fn rejected_target_construction_returns_the_original_entity_identity_for_retry() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let definition = Accounts {
        reports: Arc::clone(&reports),
    };
    let capacity = EntityCapacity::new(
        NonZeroUsize::new(1).expect("one resident"),
        NonZeroUsize::new(4).expect("four pending commands"),
    )
    .expect("valid entity capacity");
    let original = Box::<[u64]>::from([79, 83]);
    let allocation = original.as_ptr();
    let app = App::new()
        .entity_family(definition, DirectoryConfig::default(), capacity)
        .start()
        .await
        .unwrap_or_else(|_| panic!("the native account family is installed"));
    let target = app.entities::<Accounts, _>().entity(original);
    let exhausted = ActorInterface::new(
        (),
        ApplicationAddresses::from_next(u64::MAX),
        MailboxCapacity::default(),
    );
    let live = ActorInterface::new(
        (),
        app.host().allocations.clone(),
        MailboxCapacity::default(),
    );
    {
        let ClientTargetError {
            target,
            cause: error,
        } = exhausted
            .sender_to(target)
            .err()
            .expect("exhaustion returns the complete original target");
        assert_eq!(target.id().as_ptr(), allocation);
        assert_eq!(&**target.id(), &[79, 83]);
        assert!(matches!(
            error,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        let ClientTargetError {
            target,
            cause: error,
        } = exhausted
            .client_to::<_, MessageProtocol<MailAddr, u64>>(target)
            .err()
            .expect("reply allocation also returns the complete original target");
        assert_eq!(target.id().as_ptr(), allocation);
        assert!(matches!(
            error,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        let sender = live
            .sender_to(target)
            .unwrap_or_else(|_| panic!("the returned original target can be retried"));
        sender
            .send(vec![89, 97])
            .await
            .expect("native Entity admission activates the original logical identity");
    }
    let report = app
        .shutdown_with_report()
        .await
        .unwrap_or_else(|_| panic!("the application joins every owned task"));
    assert!(report.actors().is_empty());
    let [family] = report.families() else {
        panic!("one declared account family retires");
    };
    let family = family
        .evidence::<Accounts>()
        .expect("the typed account family evidence");
    assert!(family.disposal_failure().is_none());
    assert_eq!(family.metrics().activations, 1);
    assert_eq!(family.metrics().residents, 0);
    let EntityShutdown::Settled {
        represented,
        entities,
    } = family.shutdown()
    else {
        panic!("the native account family settles");
    };
    assert_eq!(*represented, 1);
    assert_eq!(
        entities.as_slice(),
        [EntityId::new(Box::<[u64]>::from([79, 83]))]
    );
    let reports = reports.lock().expect("complete original account reports");
    assert_eq!(reports.len(), 1);
    for report in &*reports {
        match report {
            AccountReport::Retired(id, _activation, joined, report) => {
                assert_eq!(&**id.get(), &[79, 83]);
                assert!(
                    joined.is_ok(),
                    "fenced retirement joins the exact account task"
                );
                assert_eq!(report.retirement(), RetirementAssessment::Established);
                assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
            }
            AccountReport::ActivationFailed(id, activation, _failure) => {
                panic!("unexpected account activation failure: {id:?} {activation:?}");
            }
            AccountReport::AdmissionRefused(id, failure) => {
                panic!("unexpected account admission refusal: {id:?} {failure:?}");
            }
            AccountReport::ForcedRetirement(id, activation, failure) => {
                panic!("unexpected forced account retirement: {id:?} {activation:?} {failure:?}");
            }
        }
    }
}
