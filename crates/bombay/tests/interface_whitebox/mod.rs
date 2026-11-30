mod invocation;
use crate::RetirementOutcome;
use crate::actors::ActorExt;
#[cfg(feature = "remote")]
use crate::application::{ApplicationScope, MailboxCapacity};
#[cfg(feature = "remote")]
use crate::remote::ExportError;
use behavior::{AllocationRejection, BehaviorBase, MessageProtocol, Never, User};
use behavior_actors::{Exit, StopOnShutdown};
use core::num::NonZeroUsize;
#[cfg(feature = "remote")]
use std::error::Error as StdError;
#[cfg(feature = "remote")]
use std::ptr;
use std::sync::{Arc, Mutex};

use crate::address::{ApplicationAddresses, MailAddr};
use crate::application::{Application, ExternalActor, ExternalActorError};
use crate::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityActivationError,
    EntityCapacity, EntityDefinition, EntityId, EntityRetirement, EntityShutdown,
};
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::{
    ActorFailureAssessment, ActorRetirement, ActorRetirementReport, ActorSpace, Completion,
    RetirementAssessment, ShutdownLedger,
};

enum AccountReport {
    ActivationFailed(
        EntityId<Box<[u64]>>,
        ActivationId,
        EntityActivationError<Never, StopOnShutdown<ShutdownLedger>, Never>,
    ),
    AdmissionRefused(EntityId<Box<[u64]>>, AdmissionFailure<Vec<u64>>),
    ForcedRetirement(EntityId<Box<[u64]>>, ActivationId, DrainFailure),
    Retired(
        EntityId<Box<[u64]>>,
        ActivationId,
        EntityRetirement<Accounts>,
        ActorRetirementReport,
    ),
}

struct Accounts {
    reports: Arc<Mutex<Vec<AccountReport>>>,
}

#[derive(Clone, Copy)]
struct AccountsRole;

impl EntityDefinition for Accounts {
    type Id = Box<[u64]>;
    type Behavior = StopOnShutdown<ShutdownLedger>;
    type Hosts = ActorSpace<ShutdownLedger>;
    type HydrationError = Never;
    type Terminal = Never;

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
        failure: EntityActivationError<Never, Self::Behavior, Never>,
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
        retirement: EntityRetirement<Accounts>,
        retirement_report: ActorRetirementReport,
    ) {
        self.reports
            .lock()
            .expect("account report custody")
            .push(AccountReport::Retired(
                id.clone(),
                activation,
                retirement,
                retirement_report,
            ));
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "retain the original allocation refusal, identity, retry and full retirement in one independent journey"
)]
async fn rejected_target_construction_returns_the_original_entity_identity_for_retry() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let definition = Accounts {
        reports: Arc::clone(&reports),
    };
    let capacity = EntityCapacity::new(
        NonZeroUsize::new(1).expect("one resident"),
        NonZeroUsize::new(4).expect("four pending commands"),
    );
    let original = Box::<[u64]>::from([79, 83]);
    let allocation = original.as_ptr();
    let (outcome, _root_report, root, notifications, families) = Application::new(
        ShutdownLedger {
            entries: vec![73],
            received: Vec::new(),
        }
        .stop_on_shutdown(),
    )
    .entity_family(
        AccountsRole,
        definition,
        DirectoryConfig::default(),
        capacity,
    )
    .run_with(|mut application| async move {
        let target = application.entities(AccountsRole).entity(original);
        let allocations = application.allocations.clone();
        application.allocations = ApplicationAddresses::from_next(u64::MAX);
        let (target, error) = application
            .sender_to(target)
            .err()
            .expect("exhaustion returns the complete original target");
        assert_eq!(target.id().as_ptr(), allocation);
        assert_eq!(&**target.id(), &[79, 83]);
        assert!(matches!(
            error,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        let (target, error) = application
            .client_to::<_, MessageProtocol<MailAddr, u64>>(target)
            .err()
            .expect("reply allocation also returns the complete original target");
        assert_eq!(target.id().as_ptr(), allocation);
        assert!(matches!(
            error,
            ExternalActorError::Allocation(AllocationRejection::Exhausted)
        ));
        application.allocations = allocations;
        let sender = application
            .sender_to(target)
            .unwrap_or_else(|_| panic!("the returned original target can be retried"));
        sender
            .send(vec![89, 97])
            .await
            .expect("native Entity admission activates the original logical identity");
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        sender.address()
    })
    .await
    .unwrap_or_else(|_| panic!("the actual caller host is entered"))
    .into_parts();
    let (sender, cleanup) = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the original caller completes"));
    assert!(matches!(&cleanup, Ok(())));
    let notifications = notifications.expect("both root notification results remain independent");
    notifications
        .termination
        .expect("actual root termination notification");
    notifications
        .retirement
        .expect("actual joined root report notification");
    let (_, root) = root.expect("independent original root retirement");
    assert_eq!(root.completion(), Some(&Completion::Stopped));
    assert_eq!(root.behavior().expect("root retained").base().entries, [73]);
    let (family, ()) = families;
    let (AccountsRole, family_retirement) = family.expect("family received");
    let (shutdown, metrics, disposal) = family_retirement.into_parts();
    assert!(disposal.is_none());
    assert_eq!(metrics.activations, 1);
    assert_eq!(metrics.residents, 0);
    let EntityShutdown::Settled {
        represented,
        entities,
    } = shutdown
    else {
        panic!("the native account family settles");
    };
    assert_eq!(represented, 1);
    assert_eq!(entities, [EntityId::new(Box::<[u64]>::from([79, 83]))]);
    let reports = reports.lock().expect("complete original account reports");
    assert_eq!(reports.len(), 1);
    for report in &*reports {
        match report {
            AccountReport::Retired(id, _activation, retirement, report) => {
                assert_eq!(&**id.get(), &[79, 83]);
                let retirement = retirement.as_ref().expect("exact account task custody");
                let custody = match retirement {
                    ActorRetirement::Retained {
                        custody,
                        outcome: RetirementOutcome::Completed { completion, .. },
                    } => {
                        assert_eq!(*completion, Completion::Stopped);
                        custody
                    }
                    ActorRetirement::Retained {
                        custody,
                        outcome: RetirementOutcome::OwnerCancelled { .. },
                    } => custody,
                    _ => panic!("fenced retirement returns completion or owner cancellation"),
                };
                let actor = custody.behavior.base();
                assert_eq!(actor.entries, [79, 83]);
                assert_eq!(actor.received, [User::new(sender, vec![89, 97])]);
                assert_eq!(custody.user, []);
                assert_eq!(custody.descendants, []);
                assert_eq!(custody.child_failures, []);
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

#[tokio::test]
async fn failed_root_client_allocation_preserves_live_application_authority() {
    let (outcome, _root_report, root, notifications, ()) = Application::new(
        ShutdownLedger {
            entries: vec![13, 17],
            received: Vec::new(),
        }
        .stop_on_shutdown(),
    )
    .run_with(|mut application| async move {
        let root = application.root().address();
        application.allocations = ApplicationAddresses::from_next(u64::MAX);
        let client = application.client::<MessageProtocol<MailAddr, u64>>();
        assert!(matches!(
            client,
            Err(ExternalActorError::Allocation(
                AllocationRejection::Exhausted
            ))
        ));
        let sender = application.sender();
        assert!(matches!(
            sender,
            Err(ExternalActorError::Allocation(
                AllocationRejection::Exhausted
            ))
        ));
        assert_eq!(application.root().address(), root);
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
    })
    .await
    .unwrap_or_else(|_| panic!("the actual caller host is entered"))
    .into_parts();
    let ((), cleanup) = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("work completed"));
    cleanup.expect("the actual cleanup producer completed independently");
    let notifications = notifications.expect("both original root notification results survive");
    notifications
        .termination
        .expect("actual ordinary termination notification");
    notifications
        .retirement
        .expect("actual joined retirement notification");
    let (_, retirement) = root.expect("the original root retirement remains available");
    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
    let custody = retirement
        .custody()
        .expect("the root retains its original data");
    assert_eq!(custody.behavior.base().entries, [13, 17]);
    assert_eq!(custody.behavior.base().received, []);
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn export_client_refusals_keep_originals_and_native_allocation_cause() {
    let scope = ApplicationScope {
        allocations: ApplicationAddresses::from_next(u64::MAX - 2),
        client_capacity: MailboxCapacity::default(),
        mailbox_capacity: MailboxCapacity::default(),
    };
    let external = scope.external::<MessageProtocol<MailAddr, u64>>().unwrap();
    let external_recipient = external.recipient();
    let expected_external = external_recipient.clone();
    let (outcome, _root_report, native, notifications, ()) = scope
        .with_root(
            ShutdownLedger {
                entries: vec![13, 17],
                received: Vec::new(),
            }
            .stop_on_shutdown(),
        )
        .run_with(move |application| async move {
            let root = application.root().established_recipient();
            let expected_root = root.clone();
            let unowned =
                application.export_client::<_, MessageProtocol<MailAddr, u64>>(external_recipient);
            let available =
                application.export_client::<_, MessageProtocol<MailAddr, u64>>(root.clone());
            let construction = application.export_client::<_, MessageProtocol<MailAddr, u64>>(root);
            let shutdown = application.shutdown();
            let report = application.lifecycle().retirement().await;
            (
                unowned,
                available,
                construction,
                expected_root,
                shutdown,
                report,
                external,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Application starts"))
        .into_parts();
    let (originals, cleanup) = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the original Work results are retained"));
    let (_, retirement) = native.expect("the original root joins");
    let notifications = notifications.expect("both notification results are acquired");
    let (unowned, available, construction, expected_root, shutdown, report, external) = originals;
    assert!(cleanup.is_ok());
    assert!(notifications.termination.is_ok());
    assert!(notifications.retirement.is_ok());
    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
    let custody = retirement
        .custody()
        .expect("the native root state survives");
    assert_eq!(custody.behavior.base().entries, [13, 17]);
    assert_eq!(custody.behavior.base().received, []);
    assert_eq!(custody.descendants, []);
    assert_eq!(custody.child_failures, []);
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert!(shutdown.is_ok());
    assert!(matches!(
        &unowned,
        Err((target, ExportError::UnownedTarget)) if target == &expected_external
    ));
    assert!(
        available.is_ok(),
        "the refusal preserves the last available reply endpoint"
    );
    let (returned_root, error) = construction
        .as_ref()
        .err()
        .expect("the owned root retains its native reply-allocation refusal");
    let ExportError::Endpoint { cause } = error else {
        panic!("native reply allocation retains its exact endpoint cause");
    };
    let ExternalActorError::Allocation(rejection) = cause;
    let source = StdError::source(error).expect("the actual native cause is chained");
    let retained_address = ptr::from_ref(source).addr();
    let original_address = ptr::from_ref(cause).addr();
    let allocation = StdError::source(cause).expect("the actual allocation cause is retained");
    assert_eq!(returned_root, &expected_root);
    assert_eq!(*rejection, AllocationRejection::Exhausted);
    assert_eq!(retained_address, original_address);
    assert_eq!(allocation.to_string(), rejection.to_string());
    drop((
        unowned,
        available,
        construction,
        external,
        expected_external,
        expected_root,
    ));
}

#[test]
fn external_actor_drop_publishes_normal_termination_to_its_exact_recipient() {
    let allocations = ApplicationAddresses::new();
    let external = ExternalActor::<MessageProtocol<MailAddr, u64>>::establish(
        &allocations,
        crate::MailboxCapacity::default(),
    )
    .expect("the external actor is established");
    let address = external.address();
    let recipient = external.recipient().interpret(&mut ExtractLocalEndpoint);
    let description = format!("{external:?}");
    assert!(description.contains("ExternalActor"));
    assert!(description.contains(&format!("{address:?}")));

    drop(external);
    let terminal = recipient.termination_observation().try_get();
    assert_eq!(terminal, Some(Ok(Exit::Normal)));
}
