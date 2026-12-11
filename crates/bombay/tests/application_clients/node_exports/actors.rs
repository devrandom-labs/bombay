//! Concrete actors for the single-Node consumer; every fold returns typed Actions.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::counter::{Counter, CounterMessage};
use super::super::ledger::MailLedger;
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Births, ChildChoice,
    ChildCreationOutcome, CreateChild, CreationEvent, CreationSequence, CreationSettlement,
    CreationSettlements, Creations, EstablishedActor, EstablishedDelivery, EstablishedRecipient,
    InitializationTurn, ItemSettlement, MessageProtocol, Never, Protocol, SettledItem, Step,
};
use bombay::entity::{
    ActivationId, AdmissionFailure, DrainFailure, EntityActivationError, EntityDefinition, EntityId,
};
use bombay::prelude::StopOnShutdown;
use bombay::{ActorRetirementReport, MailAddr};
use std::sync::{Arc, Mutex};
use tokio::task::JoinError;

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

pub(super) enum CounterReport {
    #[expect(
        dead_code,
        reason = "retain complete activation failures; this successful fixture rejects that entire variant"
    )]
    Activation(
        EntityId<u64>,
        ActivationId,
        EntityActivationError<Never, ManagedCounter>,
    ),
    #[expect(
        dead_code,
        reason = "retain complete admission failures; this successful fixture rejects that entire variant"
    )]
    Admission(EntityId<u64>, AdmissionFailure<CounterMessage>),
    #[expect(
        dead_code,
        reason = "retain complete forced-retirement failures; this successful fixture rejects that entire variant"
    )]
    Forced(EntityId<u64>, ActivationId, DrainFailure),
    Retired(
        EntityId<u64>,
        ActivationId,
        Result<(), JoinError>,
        ActorRetirementReport,
    ),
}

pub(super) struct Counters {
    pub(super) reports: Arc<Mutex<Vec<CounterReport>>>,
}

impl EntityDefinition for Counters {
    type Id = u64;
    type Behavior = ManagedCounter;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the owning hydration port transfers the actor only when polled"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<ManagedCounter, Never> {
        Ok(Counter::new().stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        id: EntityId<u64>,
        activation: ActivationId,
        failure: EntityActivationError<Never, ManagedCounter>,
    ) {
        self.reports
            .lock()
            .unwrap()
            .push(CounterReport::Activation(id, activation, failure));
    }

    fn admission_refused(&self, id: EntityId<u64>, failure: AdmissionFailure<CounterMessage>) {
        self.reports
            .lock()
            .unwrap()
            .push(CounterReport::Admission(id, failure));
    }

    fn forced_retirement(
        &self,
        id: &EntityId<u64>,
        activation: ActivationId,
        failure: DrainFailure,
    ) {
        self.reports
            .lock()
            .unwrap()
            .push(CounterReport::Forced(*id, activation, failure));
    }

    fn retired(
        &self,
        id: &EntityId<u64>,
        activation: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        self.reports
            .lock()
            .unwrap()
            .push(CounterReport::Retired(*id, activation, joined, report));
    }
}
