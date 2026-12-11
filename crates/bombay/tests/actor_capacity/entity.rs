use super::{
    ArchiveReply, DocumentCommand, Library, LibraryCommand, Listing, Receipt, capacity,
    held_addresses, running_with,
};
use crate::application_support::within;
use bombay::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityActivationError,
    EntityCapacity, EntityDefinition, EntityId,
};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use communication::TrySendError;
use core::num::NonZeroUsize;
use std::ptr;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use tokio::task::JoinError;

/// One joined library incarnation as the family reported it.
struct RetiredLibrary {
    id: EntityId<u64>,
    joined: Result<(), JoinError>,
    report: ActorRetirementReport,
}

#[derive(Default)]
struct Reports {
    startups: Vec<EntityId<u64>>,
    admissions: Vec<EntityId<u64>>,
    drains: Vec<EntityId<u64>>,
    retirements: Vec<RetiredLibrary>,
}

struct Catalogue {
    /// The birth reply endpoint, established once the application runs.
    reply: Arc<OnceLock<EstablishedRecipient<ArchiveReply>>>,
    reports: Arc<Mutex<Reports>>,
}

impl EntityDefinition for Catalogue {
    type Id = u64;
    type Behavior = StopOnShutdown<Library>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "hydrate only when the native family polls its owned work"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        let reply = self
            .reply
            .get()
            .expect("the test establishes the birth reply endpoint before any visit")
            .clone();
        Ok(Library::replying_to(reply))
    }

    fn activation_failed(
        &self,
        id: EntityId<u64>,
        _: ActivationId,
        _: EntityActivationError<Never, Self::Behavior>,
    ) {
        self.reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .startups
            .push(id);
    }

    fn admission_refused(&self, id: EntityId<u64>, _: AdmissionFailure<LibraryCommand>) {
        self.reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .admissions
            .push(id);
    }

    fn forced_retirement(&self, id: &EntityId<u64>, _: ActivationId, _: DrainFailure) {
        self.reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drains
            .push(*id);
    }

    fn retired(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        self.reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retirements
            .push(RetiredLibrary {
                id: *id,
                joined,
                report,
            });
    }
}

#[tokio::test(flavor = "current_thread")]
async fn installed_entity_family_carries_actor_limit_into_fresh_descendants_and_retirement() {
    let reply = Arc::new(OnceLock::new());
    let reports = Arc::new(Mutex::new(Reports::default()));
    let application = running_with(App::new().mailbox_capacity(capacity(2)).entity_family(
        Catalogue {
            reply: Arc::clone(&reply),
            reports: Arc::clone(&reports),
        },
        DirectoryConfig::default(),
        EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN).expect("valid entity capacity"),
    ))
    .await;
    let mut archives = application
        .external::<ArchiveReply>()
        .expect("the child reply endpoint starts");
    reply
        .set(archives.recipient())
        .unwrap_or_else(|_| panic!("the birth reply endpoint is established once"));
    let libraries = application.entities::<Catalogue, _>();
    let library = libraries.entity(7);
    let mut caller = application
        .external::<Receipt>()
        .expect("the actual document caller starts");
    let visitor = vec![7].into_boxed_slice();
    let visitor_identity = visitor.as_ptr().addr();
    caller
        .send(&library, LibraryCommand::Visit(visitor, caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the actual visit activates its library"));
    let visit = within(caller.receive())
        .await
        .expect("the actual library processed its original visitor");
    assert_eq!(visit.message, 1);
    let archive = within(archives.receive())
        .await
        .expect("a family activation commits its fresh child")
        .message;
    let mut identities = Vec::new();
    for value in 0..2 {
        let document = vec![value].into_boxed_slice();
        identities.push(document.as_ptr().addr());
        let admission = caller.try_send(&archive, DocumentCommand::Store(document));
        assert!(admission.is_ok());
    }
    let document = vec![2].into_boxed_slice();
    let identity = document.as_ptr();
    let admission = caller.try_send(&archive, DocumentCommand::Store(document));
    let Err(TrySendError::Full(DocumentCommand::Store(document))) = admission else {
        panic!("Entity family startup must carry the selected limit into ordinary births");
    };
    assert!(ptr::eq(identity, document.as_ptr()));
    assert_eq!(&*document, &[2]);
    caller
        .send(&archive, DocumentCommand::Count(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the accepted prefix precedes its count"));
    let receipt = within(caller.receive())
        .await
        .expect("the Entity child processes the accepted prefix");
    assert_eq!(receipt.message, 2);
    assert_eq!(held_addresses(&application, &archive).await, identities);
    let mut visitors = application
        .external::<Listing>()
        .expect("a visitor listing endpoint starts");
    visitors
        .send(&library, LibraryCommand::Visitors(visitors.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the live library admits its listing request"));
    let listed = within(visitors.receive())
        .await
        .expect("the library lists its visitors");
    assert_eq!(listed.message, [visitor_identity]);

    let retired = within(libraries.retire_entity(&7)).await;
    assert!(retired.is_ok());
    let report = crate::application_support::retired(application).await;
    assert_eq!(report.actors().len(), 0);
    assert_eq!(report.families().len(), 1);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    let reports = reports.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(reports.startups.len(), 0);
    assert_eq!(reports.admissions.len(), 0);
    assert_eq!(reports.drains.len(), 0);
    assert_eq!(reports.retirements.len(), 1);
    let retired = &reports.retirements[0];
    assert_eq!(*retired.id.get(), 7);
    assert!(retired.joined.is_ok());
    assert_eq!(
        retired.report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        retired.report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}
