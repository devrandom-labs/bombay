use bombay::actors::ActorExt;
use bombay::behavior::{Actions, BehaviorActed, Never};
use bombay::entity::{
    ActivationId, AdmissionFailure, DrainFailure, EntityActivationError, EntityDefinition,
    EntityId,
};
use bombay::prelude::{ActorRef, RunningApp, StopOnShutdown};
use bombay::{ActorRetirementReport, DeclaredFamily};
use tokio::task::JoinError;

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Default)]
struct Unregistered;

#[bombay::actor]
impl Unregistered {
    const fn value(&self) -> u64 {
        0
    }
}

struct Account;

#[bombay::actor]
impl Account {
    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct Accounts;

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type HydrationError = Never;

    async fn hydrate(
        &self,
        _: EntityId<Self::Id>,
    ) -> Result<Self::Behavior, Self::HydrationError> {
        Ok(Account.stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<Self::Id>,
        _: ActivationId,
        _: EntityActivationError<Self::HydrationError, Self::Behavior>,
    ) {
    }

    fn admission_refused(&self, _: EntityId<Self::Id>, _: AdmissionFailure<u64>) {}

    fn forced_retirement(&self, _: &EntityId<Self::Id>, _: ActivationId, _: DrainFailure) {}

    fn retired(
        &self,
        _: &EntityId<Self::Id>,
        _: ActivationId,
        _: Result<(), JoinError>,
        _: ActorRetirementReport,
    ) {
    }
}

fn registered(app: &RunningApp<(Counter, ())>) {
    let _counter: ActorRef<Counter> = app.actor::<Counter, _>();
}

fn unregistered_actor(app: &RunningApp<(Counter, ())>) {
    let _missing = app.actor::<Unregistered, _>();
}

fn undeclared_family(app: &RunningApp<(Counter, ()), ()>) {
    let _missing = app.entities::<Accounts, _>();
}

fn declared_family(app: &RunningApp<(), (DeclaredFamily<Accounts>, ())>) {
    let _accounts = app.entities::<Accounts, _>();
}

fn main() {}
