mod application_support;
use application_support::{retired_clean, within};
use behavior_actors::{ShutdownRejection, ShutdownRequested};
use bombay::behavior::{
    ActiveTurn, Behavior, BehaviorBase, Births, ChildCreationOutcome, CreateChild, CreationEvent,
    CreationSequence, CreationSettlement, CreationSettlements, Creations, EstablishedActor,
    EstablishedDelivery, Here, Ingress, InitializationTurn, InterpretInstalledActor,
    ItemSettlement, MessageProtocol, SettledItem,
};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, InstalledActor, RetirementAssessment};
use core::{
    future::Future,
    task::{Context, Poll, Waker},
};

type Worker = StopOnShutdown<ChildLedger>;
type CreatorChildren = Worker;
type CreatorEvent = CreationEvent<MailAddr, CreatorChildren, CreatorCommand>;
type CreatorSends = Vec<EstablishedDelivery<ServiceReplies>>;
type ChildCreations = <Births<CreatorChildren> as CreationSettlements<MailAddr>>::Settlements;
type ServiceReplies = MessageProtocol<MailAddr, ServiceReply>;

enum ServiceReply {
    Exported(EstablishedActor<Worker>, EstablishedActor<Worker>),
    Processed(u64),
}
enum ChildCommand {
    Inspect(EstablishedRecipient<ServiceReplies>),
}
struct ChildLedger {
    amount: u64,
}
#[bombay::actor(sends = pub(crate) { replies: Vec<EstablishedDelivery<ServiceReplies>>, })]
impl ChildLedger {
    fn receive(&mut self, _: MailAddr, command: ChildCommand) -> BehaviorActed<Self> {
        let ChildCommand::Inspect(reply) = command;
        Ok(Actions::cont().send_replies(EstablishedDelivery::new(
            reply,
            ServiceReply::Processed(self.amount),
        )))
    }
}

enum CreatorCommand {
    Export(EstablishedRecipient<ServiceReplies>),
}
#[derive(Default)]
struct Creator {
    returned_creations: Vec<ChildCreations>,
    committed_children: Vec<EstablishedActor<Worker>>,
}
impl Protocol for Creator {
    type Addr = MailAddr;
    type Msg = CreatorCommand;
}
impl BehaviorBase for Creator {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}
impl Behavior for Creator {
    type Protocol = Self;
    type Event = CreatorEvent;
    type Sends = CreatorSends;
    type Ph = Never;
    type Error = Never;
    type Birth = Births<CreatorChildren>;
    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let mut creation_sequence = CreationSequence::new();
        let target_creation = creation_sequence
            .issue()
            .expect("the actual creator issues A's correlation");
        let sibling_creation = creation_sequence
            .issue()
            .expect("the actual creator issues B's correlation");
        let children = Creations::one(CreateChild::birth(
            target_creation,
            ChildLedger { amount: 11 }.stop_on_shutdown(),
        ))
        .and(CreateChild::birth(
            sibling_creation,
            ChildLedger { amount: 17 }.stop_on_shutdown(),
        ));
        Ok(Actions::create(children))
    }
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            CreationEvent::Settlements(settled) => {
                let original = settled.into_settlement();
                let CreationSettlement::Settled(children) = &original else {
                    panic!("actual creation traversal")
                };
                for child in children {
                    let SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(committed),
                    )) = child
                    else {
                        panic!("actual established children")
                    };
                    self.committed_children.push(committed.actor());
                }
                self.returned_creations.push(original);
                Ok(Actions::cont())
            }
            CreationEvent::User(user) => {
                let command = user.message;
                match command {
                    CreatorCommand::Export(reply) => {
                        let [target_actor, sibling_actor] = self.committed_children.as_slice()
                        else {
                            panic!("both actual child exports")
                        };
                        let sends = vec![EstablishedDelivery::new(
                            reply,
                            ServiceReply::Exported(target_actor.clone(), sibling_actor.clone()),
                        )];
                        Ok(Actions::new(sends, Creations::empty(), Step::Continue))
                    }
                }
            }
        }
    }
}

enum Permission {
    Granted,
    Revoked,
}
#[derive(Debug, PartialEq, Eq)]
enum StopRejection {
    Revoked,
    Expired,
    Shutdown(ShutdownRejection),
}
struct ChildService {
    installed: Option<InstalledActor<Worker>>,
    permission: Permission,
    now: u64,
}
fn request_permitted_shutdown(
    service: &mut ChildService,
    deadline: u64,
) -> Result<(), StopRejection> {
    match service.permission {
        Permission::Revoked => return Err(StopRejection::Revoked),
        Permission::Granted if service.now >= deadline => return Err(StopRejection::Expired),
        Permission::Granted => {}
    }
    service
        .installed
        .as_ref()
        .expect("the service owns its exact installed child")
        .request_shutdown(Ingress::<ShutdownRequested, Here>::new())
        .map_err(StopRejection::Shutdown)
}
impl InterpretInstalledActor<Worker> for ChildService {
    type Output = ();
    fn interpret_actor(&mut self, installed: InstalledActor<Worker>) {
        let previous = self.installed.replace(installed);
        assert!(previous.is_none(), "one actual service export attachment");
    }
}

/// Ask one child for its amount and return it beside the reply's origin.
async fn inspect(
    replies: &mut ExternalActor<ServiceReplies>,
    child: &EstablishedRecipient<ChildLedger>,
) -> (MailAddr, u64) {
    let inspected = replies
        .send(child, ChildCommand::Inspect(replies.recipient()))
        .await;
    assert!(inspected.is_ok(), "the live child admits its inspection");
    let reply = within(replies.receive())
        .await
        .expect("the live child's complete typed reply");
    let ServiceReply::Processed(amount) = reply.message else {
        panic!("a child's typed reply")
    };
    (reply.from, amount)
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one actual application trace keeps each refusal, the permitted stop and the joined report contiguous"
)]
async fn service_requests_exact_child_stop_and_waits_for_joined_report() {
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(Creator::default().stop_on_shutdown())
        .await
        .expect("the creator launches");
    let mut replies = app
        .external::<ServiceReplies>()
        .expect("the actual service mailbox");
    let exported = replies
        .send(
            &root.established_recipient(),
            CreatorCommand::Export(replies.recipient()),
        )
        .await;
    assert!(exported.is_ok());
    let exports = within(replies.receive())
        .await
        .expect("real creator Actions exports");
    assert_eq!(exports.from, root.address());
    let ServiceReply::Exported(target_actor, sibling_actor) = exports.message else {
        panic!("both full actor proofs")
    };
    let mut service = ChildService {
        installed: None,
        permission: Permission::Granted,
        now: 0,
    };
    target_actor.clone().interpret_actor(&mut service);
    let installed = service
        .installed
        .clone()
        .expect("the actual installed target");
    let mut retirement = Box::pin(installed.retirement());
    let pending = retirement
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(pending, Poll::Pending));

    let target_recipient = target_actor.recipient();
    let sibling_recipient = sibling_actor.recipient();
    let (target_address, amount) = inspect(&mut replies, &target_recipient).await;
    assert_eq!(amount, 11);
    let (sibling_address, amount) = inspect(&mut replies, &sibling_recipient).await;
    assert_eq!(amount, 17);
    assert_ne!(target_address, sibling_address);

    for (permission, now, expected) in [
        (Permission::Revoked, 0, StopRejection::Revoked),
        (Permission::Granted, 10, StopRejection::Expired),
    ] {
        service.permission = permission;
        service.now = now;
        assert_eq!(
            request_permitted_shutdown(&mut service, 10),
            Err(expected),
            "the fresh stop check refuses"
        );
        assert_eq!(
            inspect(&mut replies, &target_recipient).await,
            (target_address, 11),
            "a refused stop preserves the target's user admission"
        );
        assert_eq!(
            inspect(&mut replies, &sibling_recipient).await,
            (sibling_address, 17),
            "the sibling progresses after each refusal"
        );
        let pending = retirement
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(pending, Poll::Pending),
            "a refused stop publishes no retirement"
        );
    }

    assert_eq!(
        request_permitted_shutdown(&mut service, 20),
        Ok(()),
        "the permitted stop is submitted"
    );
    let report = within(retirement).await;
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert_eq!(
        inspect(&mut replies, &sibling_recipient).await,
        (sibling_address, 17),
        "the sibling progresses after the target's joined report"
    );
    let refused = replies
        .send(
            &target_recipient,
            ChildCommand::Inspect(replies.recipient()),
        )
        .await;
    assert!(refused.is_err(), "the joined target admits nothing more");
    assert_eq!(
        installed.request_shutdown(Ingress::<ShutdownRequested, Here>::new()),
        Err(ShutdownRejection::AlreadyStopped)
    );

    let report = retired_clean(app).await;
    let [creator] = report.actors() else {
        panic!("the launched creator is the only reported actor");
    };
    assert_eq!(creator.address(), root.address());
}
