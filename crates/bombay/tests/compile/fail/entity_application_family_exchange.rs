use bombay::behavior::{Actions, BehaviorActed, Never};
use bombay::entity::{
    ActivationId, AdmissionFailure, DrainFailure, Entities, EntityActivationError,
    EntityDefinition, EntityId,
};
use bombay::{actors::ActorExt, prelude::StopOnShutdown};
use bombay::{ActorRetirementReport, DeclaredFamily, RunningApp};
use tokio::task::JoinError;

struct Account;

#[bombay::actor]
impl Account {
    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct Profile;

#[bombay::actor]
impl Profile {
    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct Accounts;
struct Profiles;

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

impl EntityDefinition for Profiles {
    type Id = u64;
    type Behavior = StopOnShutdown<Profile>;
    type HydrationError = Never;

    async fn hydrate(
        &self,
        _: EntityId<Self::Id>,
    ) -> Result<Self::Behavior, Self::HydrationError> {
        Ok(Profile.stop_on_shutdown())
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

fn exchange(app: &RunningApp<(), (DeclaredFamily<Accounts>, ())>) {
    let _: Entities<Profiles> = app.entities::<Accounts, _>();
}

fn main() {}
