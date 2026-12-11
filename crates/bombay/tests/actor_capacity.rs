//! The application's mailbox capacity bounds registered actors, their fresh
//! children and Entity activations alike.

mod application_support;

use application_support::within;
use bombay::behavior::{
    Behavior, ChildCreationOutcome, CreateChild, CreationSequence, CreationSettlement, Creations,
    CreationsSettled, ItemSettlement, MessageProtocol, SettledItem,
};
use bombay::prelude::*;
use bombay::{MailboxCapacity, RetirementAssessment};
use communication::TrySendError;
use std::ptr;

#[path = "actor_capacity/entity.rs"]
mod entity;

type Receipt = MessageProtocol<MailAddr, usize>;
/// The heap address of every document an archive holds, in arrival order.
type Listing = MessageProtocol<MailAddr, Vec<usize>>;

enum DocumentCommand {
    Store(Box<[u8]>),
    Count(EstablishedRecipient<Receipt>),
    Addresses(EstablishedRecipient<Listing>),
}

struct Archive {
    documents: Vec<Box<[u8]>>,
}

type ArchiveProtocol = <Archive as Behavior>::Protocol;
type ManagedArchive = StopOnShutdown<Archive>;
type ArchiveReply = MessageProtocol<MailAddr, EstablishedRecipient<ArchiveProtocol>>;

enum LibraryCommand {
    Visit(Box<[u8]>, EstablishedRecipient<Receipt>),
    Visitors(EstablishedRecipient<Listing>),
}

struct Library {
    visitors: Vec<Box<[u8]>>,
    archive: Option<ManagedArchive>,
    reply: EstablishedRecipient<ArchiveReply>,
    settlements: Vec<CreationsSettled<MailAddr, ManagedArchive>>,
}

impl Library {
    fn replying_to(reply: EstablishedRecipient<ArchiveReply>) -> StopOnShutdown<Self> {
        Self {
            visitors: Vec::new(),
            archive: Some(
                Archive {
                    documents: Vec::new(),
                }
                .stop_on_shutdown(),
            ),
            reply,
            settlements: Vec::new(),
        }
        .stop_on_shutdown()
    }
}

#[bombay::actor(
    births = { archive: ManagedArchive },
    creation_settlements = return_to_creator,
    sends = {
        archives: Vec<EstablishedDelivery<ArchiveReply>>,
        receipts: Vec<EstablishedDelivery<Receipt>>,
        listings: Vec<EstablishedDelivery<Listing>>,
    },
)]
impl Library {
    fn receive(&mut self, command: LibraryCommand) -> BehaviorActed<Self> {
        match command {
            LibraryCommand::Visit(visitor, reply) => {
                self.visitors.push(visitor);
                Ok(Actions::cont().with_send(EstablishedDelivery::new(reply, self.visitors.len())))
            }
            LibraryCommand::Visitors(reply) => Ok(Actions::cont()
                .with_send(EstablishedDelivery::new(reply, addresses(&self.visitors)))),
        }
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "the owning actor algebra returns complete typed Actions through its existing error carrier"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        let mut sequence = CreationSequence::new();
        let id = sequence.issue().expect("one fresh archive request");
        let archive = self
            .archive
            .take()
            .expect("the original archive starts once");
        Ok(Actions::create(Creations::one(CreateChild::birth(
            id, archive,
        ))))
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "the owning actor algebra returns complete typed Actions through its existing error carrier"
    )]
    fn creations_settled(
        &mut self,
        settled: CreationsSettled<MailAddr, LibraryChildren>,
    ) -> BehaviorActed<Self> {
        let settlement = settled.into_settlement();
        let mut actions = Actions::cont();
        if let CreationSettlement::Settled(creations) = &settlement {
            for creation in creations {
                if let SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(archive),
                )) = creation
                {
                    actions = actions.with_send(EstablishedDelivery::new(
                        self.reply.clone(),
                        archive.actor().recipient(),
                    ));
                }
            }
        }
        self.settlements.push(CreationsSettled::new(settlement));
        Ok(actions)
    }
}

#[bombay::actor(sends = {
    receipts: Vec<EstablishedDelivery<Receipt>>,
    listings: Vec<EstablishedDelivery<Listing>>,
})]
impl Archive {
    fn receive(&mut self, command: DocumentCommand) -> BehaviorActed<Self> {
        match command {
            DocumentCommand::Store(document) => {
                self.documents.push(document);
                Ok(Actions::cont())
            }
            DocumentCommand::Count(recipient) => Ok(Actions::cont()
                .with_send(EstablishedDelivery::new(recipient, self.documents.len()))),
            DocumentCommand::Addresses(recipient) => Ok(Actions::cont().with_send(
                EstablishedDelivery::new(recipient, addresses(&self.documents)),
            )),
        }
    }
}

fn addresses(documents: &[Box<[u8]>]) -> Vec<usize> {
    documents
        .iter()
        .map(|document| document.as_ptr().addr())
        .collect()
}

fn capacity(minimum: usize) -> MailboxCapacity {
    MailboxCapacity::new(minimum).expect("a supported positive minimum")
}

async fn running_with<Actors: Registrations, Families: FamilyDeclarations>(
    application: App<Actors, Families>,
) -> RunningApp<Actors, Families> {
    within(application.start())
        .await
        .expect("the application starts")
}

async fn running(capacity: MailboxCapacity) -> RunningApp {
    running_with(App::new().mailbox_capacity(capacity)).await
}

async fn retired_cleanly(application: RunningApp) {
    within(application.shutdown())
        .await
        .expect("the application retires cleanly");
}

/// Read the heap address of every document `archive` holds.
async fn held_addresses<Actors: Registrations, Families: FamilyDeclarations>(
    application: &RunningApp<Actors, Families>,
    archive: &EstablishedRecipient<ArchiveProtocol>,
) -> Vec<usize> {
    let mut listing = application
        .external::<Listing>()
        .expect("a listing endpoint starts");
    listing
        .send(archive, DocumentCommand::Addresses(listing.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the live archive admits its listing request"));
    within(listing.receive())
        .await
        .expect("the archive lists its documents")
        .message
}

#[tokio::test(flavor = "current_thread")]
async fn root_limit_preserves_rejection_retry_prefix_and_complete_retirement() {
    let documents: Vec<_> = (0..5).map(|value| vec![value].into_boxed_slice()).collect();
    let identities = addresses(&documents);
    let mut application = running(capacity(3)).await;
    let archive = within(
        application.launch(
            Archive {
                documents: Vec::new(),
            }
            .stop_on_shutdown(),
        ),
    )
    .await
    .expect("the archive launches");
    let mut caller = application
        .external::<Receipt>()
        .expect("an actual receipt endpoint");
    let recipient = archive.established_recipient();
    let mut documents = documents.into_iter();
    for _ in 0..4 {
        let document = documents.next().expect("the original accepted prefix");
        let admission = caller.try_send(&recipient, DocumentCommand::Store(document));
        assert!(admission.is_ok());
    }
    let document = documents.next().expect("the original fifth document");
    let identity = document.as_ptr();
    let admission = caller.try_send(&recipient, DocumentCommand::Store(document));
    let Err(TrySendError::Full(DocumentCommand::Store(document))) = admission else {
        panic!("the fifth document must return intact on saturation");
    };
    assert!(ptr::eq(identity, document.as_ptr()));
    caller
        .send(&recipient, DocumentCommand::Count(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("count admitted"));
    let receipt = within(caller.receive())
        .await
        .expect("the accepted prefix is processed");
    assert_eq!(receipt.from, archive.address());
    assert_eq!(receipt.message, 4);
    caller
        .send(&recipient, DocumentCommand::Store(document))
        .await
        .unwrap_or_else(|_| panic!("the original rejection is retryable"));
    caller
        .send(&recipient, DocumentCommand::Count(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the final count is admitted"));
    let receipt = within(caller.receive())
        .await
        .expect("all accepted documents precede the reply");
    assert_eq!(receipt.message, 5);
    assert_eq!(held_addresses(&application, &recipient).await, identities);

    let report = application_support::retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), archive.address());
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_saturated_actor_keeps_its_limit_through_shutdown_and_still_retires() {
    let mut application = running(capacity(2)).await;
    let archive = within(
        application.launch(
            Archive {
                documents: Vec::new(),
            }
            .stop_on_shutdown(),
        ),
    )
    .await
    .expect("the archive launches");
    let caller = application
        .external::<Receipt>()
        .expect("the real sending identity starts");
    let recipient = archive.established_recipient();
    for value in 0..2 {
        let admission = caller.try_send(
            &recipient,
            DocumentCommand::Store(vec![value].into_boxed_slice()),
        );
        assert!(admission.is_ok());
    }
    let document = vec![9].into_boxed_slice();
    let identity = document.as_ptr();
    let admission = caller.try_send(&recipient, DocumentCommand::Store(document));
    let Err(TrySendError::Full(DocumentCommand::Store(document))) = admission else {
        panic!("the application limit must apply to the actual actor mailbox");
    };
    assert!(ptr::eq(identity, document.as_ptr()));
    assert_eq!(&*document, &[9]);
    retired_cleanly(application).await;
}

#[tokio::test(flavor = "current_thread")]
async fn fresh_child_inherits_the_limit_and_keeps_the_original_documents() {
    let mut application = running(capacity(2)).await;
    let mut archives = application
        .external::<ArchiveReply>()
        .expect("the birth reply endpoint starts");
    let library = within(application.launch(Library::replying_to(archives.recipient())))
        .await
        .expect("the library launches");
    let born = within(archives.receive())
        .await
        .expect("the interpreter committed a fresh archive");
    assert_eq!(born.from, library.address());
    let archive = born.message;
    let mut caller = application
        .external::<Receipt>()
        .expect("the archive receipt endpoint starts");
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
        panic!("a fresh child must inherit the creator's actor limit");
    };
    assert!(ptr::eq(identity, document.as_ptr()));
    caller
        .send(&archive, DocumentCommand::Count(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the accepted child prefix precedes its count"));
    let receipt = within(caller.receive())
        .await
        .expect("the child processed both originals");
    assert_eq!(receipt.message, 2);
    caller
        .send(&archive, DocumentCommand::Store(document))
        .await
        .unwrap_or_else(|_| panic!("the original child rejection is retryable"));
    caller
        .send(&archive, DocumentCommand::Count(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the child final count is admitted"));
    let receipt = within(caller.receive())
        .await
        .expect("all three original child inputs are processed");
    assert_eq!(receipt.message, 3);
    identities.push(identity.addr());
    assert_eq!(held_addresses(&application, &archive).await, identities);

    // The creator joins its child before its own retirement is established.
    let report = application_support::retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), library.address());
    let closed = caller.try_send(&archive, DocumentCommand::Store(Box::default()));
    assert!(matches!(closed, Err(TrySendError::Closed(_))));
}
