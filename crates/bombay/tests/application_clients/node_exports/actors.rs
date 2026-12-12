//! Concrete actors for the single-Node consumer; every fold returns typed Actions.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::counter::Counter;
use super::super::ledger::MailLedger;
use bombay::MailAddr;
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Births, ChildChoice,
    ChildCreationOutcome, CreateChild, CreationEvent, CreationSequence, CreationSettlement,
    CreationSettlements, Creations, EstablishedActor, EstablishedDelivery, EstablishedRecipient,
    InitializationTurn, ItemSettlement, MessageProtocol, Never, Protocol, SettledItem, Step,
};
use bombay::prelude::StopOnShutdown;

pub(super) type ManagedCounter = StopOnShutdown<Counter>;
type Children = ChildChoice<ManagedCounter, ChildChoice<MailLedger, Never>>;
type ChildCreations = <Births<Children> as CreationSettlements<MailAddr>>::Settlements;
pub(super) type Exports = MessageProtocol<MailAddr, ActorExports>;

pub(super) struct ActorExports {
    pub(super) counter: EstablishedActor<ManagedCounter>,
    pub(super) sibling: EstablishedActor<ManagedCounter>,
    pub(super) ledger: EstablishedActor<MailLedger>,
}

#[derive(Default)]
pub(super) struct Creator {
    pub(super) counters: Vec<EstablishedActor<ManagedCounter>>,
    pub(super) ledger: Option<EstablishedActor<MailLedger>>,
    pub(super) creations: Vec<ChildCreations>,
}

impl Protocol for Creator {
    type Addr = MailAddr;
    type Msg = EstablishedRecipient<Exports>;
}

impl BehaviorBase for Creator {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Creator {
    type Protocol = Self;
    type Event = CreationEvent<MailAddr, Children, EstablishedRecipient<Exports>>;
    type Sends = Vec<EstablishedDelivery<Exports>>;
    type Ph = Never;
    type Error = Never;
    type Birth = Births<Children>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let mut sequence = CreationSequence::new();
        let counter = sequence.issue().expect("three actual child IDs fit");
        let sibling = sequence.issue().expect("three actual child IDs fit");
        let ledger = sequence.issue().expect("three actual child IDs fit");
        Ok(Actions::create(
            Creations::one(CreateChild::birth(
                counter,
                Children::Head(Counter::new().stop_on_shutdown()),
            ))
            .and(CreateChild::birth(
                sibling,
                Children::Head(Counter::new().stop_on_shutdown()),
            ))
            .and(CreateChild::birth(
                ledger,
                Children::Tail(ChildChoice::Head(MailLedger {
                    entries: Vec::new(),
                })),
            )),
        ))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            CreationEvent::Settlements(settled) => {
                let original = settled.into_settlement();
                if let CreationSettlement::Settled(children) = &original {
                    for child in children {
                        match child {
                            SettledItem::Attempted(ItemSettlement::Accepted(
                                ChildChoice::Head(ChildCreationOutcome::Established(committed)),
                            )) => self.counters.push(committed.actor()),
                            SettledItem::Attempted(ItemSettlement::Accepted(
                                ChildChoice::Tail(ChildChoice::Head(
                                    ChildCreationOutcome::Established(committed),
                                )),
                            )) => self.ledger = Some(committed.actor()),
                            _ => {}
                        }
                    }
                }
                self.creations.push(original);
                Ok(Actions::cont())
            }
            CreationEvent::User(request) => {
                let ([counter, sibling], Some(ledger)) =
                    (self.counters.as_slice(), self.ledger.as_ref())
                else {
                    return Ok(Actions::stop());
                };
                Ok(Actions::new(
                    vec![EstablishedDelivery::new(
                        request.message,
                        ActorExports {
                            counter: counter.clone(),
                            sibling: sibling.clone(),
                            ledger: ledger.clone(),
                        },
                    )],
                    Creations::empty(),
                    Step::Continue,
                ))
            }
        }
    }
}
