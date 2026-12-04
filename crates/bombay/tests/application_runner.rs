use behavior_actors::ShutdownRequested;
use bombay::behavior::{
    ActiveTurn, Behavior, BehaviorBase, EventLayer, ExactDeliveryReason, InitializationTurn,
    ItemSettlement, MessageProtocol, NoBirths, SettledItem, User,
};
use bombay::prelude::*;
use bombay::{
    ActorNotificationReceipts, ApplicationParts, ApplicationScope, Hosts, MailboxCapacity,
    RetirementOutcome, WorkOutcome,
};
use std::future::ready;
use std::ptr;
use std::time::Duration;
use tokio::time::timeout;

type Replies = MessageProtocol<MailAddr, Box<[u8]>>;
type Deliveries = Vec<EstablishedDelivery<Replies>>;

enum Command {
    Deliver(Deliveries),
    Probe(EstablishedRecipient<Replies>),
    Record(Box<[u8]>),
    Finish,
}

#[derive(Default)]
struct Producer {
    received: Vec<Box<[u8]>>,
    shutdown: Option<ShutdownRequested>,
}

impl Protocol for Producer {
    type Addr = MailAddr;
    type Msg = Command;
}

impl Behavior for Producer {
    type Protocol = Self;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, Command>>;
    type Sends = Deliveries;
    type Birth = NoBirths;
    type Ph = Never;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(request) => self.shutdown = Some(request),
            EventLayer::Inner(user) => match user.message {
                Command::Deliver(replies) => {
                    return Ok(Actions::send(replies));
                }
                Command::Probe(target) => {
                    return Ok(Actions::cont().with_send(reply(&target, 7)));
                }
                Command::Record(received) => self.received.push(received),
                Command::Finish => return Ok(Actions::stop()),
            },
        }
        Ok(Actions::cont())
    }
}

impl BehaviorBase for Producer {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

#[derive(Debug)]
struct Ping(EstablishedRecipient<Replies>);

struct Peer {
    ready: EstablishedRecipient<Replies>,
}

#[bombay::actor(sends = { replies: Deliveries })]
impl Peer {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the actor contract returns typed actions"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(reply(&self.ready, 5)))
    }

    fn receive(&mut self, ping: Ping) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(reply(&ping.0, 6)))
    }
}

struct Independent;

bombay::topology! {
    peers {
        root: Producer {}
        members { Peer(Independent) => peer; }
        peer in peer_protocol {}
        hosts { replies: Replies; peer_protocol: Peer; }
    }
}

fn reply(target: &EstablishedRecipient<Replies>, value: u8) -> EstablishedDelivery<Replies> {
    EstablishedDelivery::new(target.clone(), Box::from([value]))
}

async fn assert_reply(replies: &mut ExternalActor<Replies>, from: MailAddr, value: u8) {
    let user = replies
        .receive()
        .await
        .expect("the actor emits its acknowledgement");
    assert_eq!(user.from, from);
    assert_eq!(*user.message, [value]);
}

async fn release_and_check_replies(
    client: &mut ApplicationClient<EstablishedRecipient<Producer>, Replies>,
    signals: &mut ExternalActor<Replies>,
    identities: [*const u8; 3],
) {
    let root = MailAddr::APPLICATION_ROOT;
    for (value, identity) in [1, 2, 4].into_iter().zip(identities) {
        let received = client
            .receive()
            .await
            .expect("the client receives its original reply");
        assert_eq!(received.from, root);
        assert_eq!(*received.message, [value]);
        assert!(ptr::eq(received.message.as_ptr(), identity));
        if value == 1 {
            // One freed slot lets the delivery finish and the next root turn run.
            assert_reply(signals, root, 5).await;
            assert_reply(signals, root, 7).await;
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn runner_waits_for_client_capacity_and_closes_admission_before_draining_the_prefix() {
    let scope =
        ApplicationScope::new().client_capacity(MailboxCapacity::new(2).expect("two slots"));
    let mut signals = scope
        .external::<Replies>()
        .expect("the signal receiver starts");
    let topology = peers::Topology::new();
    let peers = Hosts::<<Peer as Behavior>::Protocol>::space(&topology).clone();
    let application = scope.with_topology(Producer::default(), topology).child(
        Independent,
        Peer {
            ready: signals.recipient(),
        }
        .stop_on_shutdown(),
    );
    let prefix = [Box::<[u8]>::from([7]), Box::from([8])];
    let identities = prefix.each_ref().map(|item| item.as_ptr());
    let root = MailAddr::APPLICATION_ROOT;

    let outcome = timeout(Duration::from_secs(5), application.run_with(|application| async move {
        let mut client = application.client::<Replies>().expect("the two-slot client starts");
        let peer_ready = signals.receive().await.expect("the independent actor starts");
        let peer_address = peer_ready.from;
        assert_ne!(peer_address, root);
        assert_eq!(*peer_ready.message, [5]);
        let peer = peers.resolve(&peer_address).expect("the actual peer registration");
        let peer = peer.established_recipient();

        let target = client.recipient();
        let signal = signals.recipient();
        let replies = [reply(&target, 1), reply(&target, 2), reply(&target, 4)];
        let reply_identities = replies.each_ref().map(|reply| reply.message.as_ptr());
        let [first, second, third] = replies;
        client.send(Command::Deliver(vec![
            first,
            second,
            reply(&signal, 3),
            third,
            reply(&signal, 5),
        ])).await.unwrap_or_else(|_| panic!("the root accepts the delivery command"));
        assert_reply(&mut signals, root, 3).await;
        client.send(Command::Probe(signal)).await
            .unwrap_or_else(|_| panic!("the root admits a probe behind the stalled turn"));

        // On this current-thread host the root yields in its pending send after the first signal.
        let mut pings = application.client_to::<_, Replies>(peer)
            .unwrap_or_else(|_| panic!("the peer client starts"));
        pings.send(Ping(pings.recipient())).await.expect("the peer accepts the ping");
        let pong = pings.receive().await.expect("the peer responds while the root is stalled");
        assert_eq!(pong.from, peer_address);
        assert_eq!(*pong.message, [6]);
        tokio::select! {
            biased;
            early = signals.receive() => panic!("the full client must stall the root turn: {early:?}"),
            () = ready(()) => {}
        }

        for item in prefix {
            client.send(Command::Record(item)).await
                .unwrap_or_else(|_| panic!("the root accepts the prefix before closure"));
        }
        client.send(Command::Finish).await.unwrap_or_else(|_| panic!("the root accepts its final command"));
        application.lifecycle().shutdown().expect("the native lifecycle closes admission");
        let late = Box::<[u8]>::from([9]);
        let identity = late.as_ptr();
        let result = client.send(Command::Record(late)).await;
        let Err(rejected) = result else {
            panic!("shutdown must refuse new ingress while the root is still live");
        };
        let Command::Record(original) = rejected.into_message() else {
            panic!("the refusal must contain the exact original command");
        };
        assert!(ptr::eq(original.as_ptr(), identity));
        assert_eq!(*original, [9]);

        release_and_check_replies(&mut client, &mut signals, reply_identities).await;
    }))
    .await.expect("runner and joined cleanup are live")
    .unwrap_or_else(|_| panic!("the current-thread runner starts"));
    let parts = outcome.into_parts();
    let () = parts.families;
    assert!(matches!(
        parts.disposition,
        WorkOutcome::Completed {
            output: (),
            cleanup: Ok(())
        }
    ));
    let RootRetirement { retirement, .. } = parts.root.expect("root retirement is joined");
    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
    let custody = retirement.custody().expect("the exact root remains");
    assert!(custody.behavior.base().shutdown.is_some());
    assert!(custody.user.is_empty());
    let [first, second] = custody.behavior.base().received.as_slice() else {
        panic!("the complete accepted prefix is processed before the final command");
    };
    assert_eq!([first.as_ptr(), second.as_ptr()], identities);
    assert_eq!([first.as_ref(), second.as_ref()], [&[7][..], &[8][..]]);
    assert!(matches!(
        parts.notifications,
        Ok(ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(())
        })
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn runner_returns_the_exact_pending_delivery_when_the_client_is_dropped() {
    let outcome = timeout(
        Duration::from_secs(5),
        Application::new(Producer::default())
            .client_capacity(MailboxCapacity::new(2).expect("two slots"))
            .run_with(|application| async move {
                let client = application
                    .client::<Replies>()
                    .expect("the two-slot client starts");
                let mut signals = application
                    .external::<Replies>()
                    .expect("the signal receiver starts");
                let recipient = client.recipient();
                let third = reply(&recipient, 4);
                let identity = third.message.as_ptr();
                client
                    .send(Command::Deliver(vec![
                        reply(&recipient, 1),
                        reply(&recipient, 2),
                        reply(&signals.recipient(), 3),
                        third,
                    ]))
                    .await
                    .unwrap_or_else(|_| panic!("the root accepts the batch"));
                assert_reply(&mut signals, MailAddr::APPLICATION_ROOT, 3).await;
                client.send(Command::Finish).await.unwrap_or_else(|_| {
                    panic!("the root accepts the command behind the stalled delivery")
                });
                drop(client);
                (recipient, identity)
            }),
    )
    .await
    .expect("dropping the client must release and retire the stalled root")
    .unwrap_or_else(|_| panic!("the current-thread runner starts"));
    let ApplicationParts {
        disposition: work,
        root: native,
        notifications,
        families: (),
        ..
    } = outcome.into_parts();
    let WorkOutcome::Completed {
        output: (recipient, identity),
        cleanup: Ok(()),
    } = work
    else {
        panic!("caller output and joined cleanup remain independent");
    };
    let RootRetirement { retirement, .. } = native.expect("root retirement is joined");
    let ActorRetirement::Retained {
        outcome:
            RetirementOutcome::Completed {
                settlements,
                completion: Completion::Stopped,
                ..
            },
        ..
    } = retirement
    else {
        panic!("the stalled actor retires with the delivery refusal");
    };
    let mut delivery_turns = settlements.iter().filter(|turn| !turn.sends.is_empty());
    let turn = delivery_turns
        .next()
        .expect("the delivery turn remains in native custody");
    let remaining_turn = delivery_turns.next();
    assert!(remaining_turn.is_none());
    let [
        SettledItem::Attempted(ItemSettlement::Rejected {
            reason: ExactDeliveryReason::ClosedRecipient,
            item,
        }),
    ] = turn.sends.as_slice()
    else {
        panic!("retirement retains exactly the refused delivery after compacting successful sends");
    };
    assert_eq!(item.to, recipient);
    assert!(ptr::eq(item.message.as_ptr(), identity));
    assert_eq!(*item.message, [4]);
    assert!(matches!(
        notifications,
        Ok(ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(())
        })
    ));
}
