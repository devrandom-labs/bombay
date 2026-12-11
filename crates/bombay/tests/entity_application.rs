//! Two native Entity families beside one registered root: bounded
//! hydration, capacity, hydration and launch refusals, passivation,
//! reactivation, forced retirement, an actor-originated admission, and an
//! Entity that owns a native child.

mod application_support;

#[path = "entity_application/nested.rs"]
mod nested;

use application_support::{retired_clean, within};
use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bombay::behavior::{
    Actions, BehaviorActed, CreateChild, CreationSequence, Creations, InterpreterRequests,
    MessageProtocol, Never,
};
use bombay::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, DrainStage,
    EntityActivationError, EntityAdmission, EntityCapacity, EntityDefinition, EntityId, EntityRef,
    EntityShutdown, Passivation, Refusal,
};
use bombay::prelude::*;
use bombay::{
    ActorFailureAssessment, ActorRetirementReport, LaunchPhase, RetiredFamily, RetirementAssessment,
};
use tokio::sync::Semaphore;
use tokio::task::JoinError;

const FIRST_ACCOUNT: u64 = 20;
const SECOND_ACCOUNT: u64 = 21;
const CAPACITY_REFUSAL: u64 = 22;
const HYDRATION_REFUSAL: u64 = 13;
const LAUNCH_REFUSAL: u64 = 14;
const FORCED_RETIREMENT: u64 = 23;
const STOP_ACCOUNT: u64 = 67;

enum RootCommand {
    Admit(EntityRef<Profiles>, u64),
}

struct Root;

#[bombay::actor(
    sends = pub(crate) { entity_admissions: InterpreterRequests<EntityAdmission<Profiles>> },
)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Root {
    fn receive(&mut self, command: RootCommand) -> BehaviorActed<Self> {
        let RootCommand::Admit(profile, value) = command;
        Ok(Actions::stop().send_entity_admissions(profile.request(value)))
    }
}

#[derive(Clone, Copy)]
enum AccountStart {
    Ready,
    Reject,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccountError {
    Initialization,
}

struct Account {
    start: AccountStart,
}

#[bombay::actor(error = AccountError)]
#[allow(
    clippy::needless_pass_by_value,
    clippy::unnecessary_wraps,
    reason = "the Behavior fold owns the command and returns the typed action algebra"
)]
impl Account {
    fn init(&mut self) -> BehaviorActed<Self> {
        match self.start {
            AccountStart::Ready => Ok(Actions::cont()),
            AccountStart::Reject => Err(AccountError::Initialization),
        }
    }

    fn receive(&mut self, command: u64) -> BehaviorActed<Self> {
        match command {
            STOP_ACCOUNT => Ok(Actions::stop()),
            _ => Ok(Actions::cont()),
        }
    }
}

/// What the profile and the child it owns did while they ran.
#[derive(Clone, Default)]
struct ProfileActivity {
    admissions: Arc<AtomicUsize>,
    workers_started: Arc<AtomicUsize>,
}

struct ProfileWorker {
    activity: ProfileActivity,
}

#[bombay::actor]
#[allow(
    clippy::unnecessary_wraps,
    clippy::unused_self,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl ProfileWorker {
    fn init(&mut self) -> BehaviorActed<Self> {
        self.activity.workers_started.fetch_add(1, Ordering::SeqCst);
        Ok(Actions::cont())
    }

    fn receive(&mut self, command: Never) -> BehaviorActed<Self> {
        match command {}
    }
}

struct Profile {
    activity: ProfileActivity,
}

#[bombay::actor(
    births = { worker: StopOnShutdown<ProfileWorker> },
    creation_settlements = retain_for_retirement,
)]
#[allow(
    clippy::needless_pass_by_value,
    clippy::unnecessary_wraps,
    clippy::unused_self,
    reason = "the Behavior fold owns the command and returns the typed action algebra"
)]
impl Profile {
    fn init(&mut self) -> BehaviorActed<Self> {
        let mut creations = CreationSequence::new();
        let worker = creations.issue().expect("the first creation ID exists");
        Ok(Actions::create(Creations::one(CreateChild::birth(
            worker,
            ProfileWorker {
                activity: self.activity.clone(),
            }
            .stop_on_shutdown(),
        ))))
    }

    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        self.activity.admissions.fetch_add(1, Ordering::SeqCst);
        Ok(Actions::cont())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HydrationFailure {
    Unavailable,
}

type AccountActivationFailure = EntityActivationError<HydrationFailure, StopOnShutdown<Account>>;

struct RefusedActivation {
    id: EntityId<u64>,
    failure: AccountActivationFailure,
}

struct ForcedAccount {
    id: EntityId<u64>,
    failure: DrainFailure,
}

struct JoinedAccount {
    id: EntityId<u64>,
    joined: Result<(), JoinError>,
    report: ActorRetirementReport,
}

#[derive(Clone)]
struct Accounts {
    hydrations_started: Arc<AtomicUsize>,
    hydration_releases: Arc<Semaphore>,
    retirements_completed: Arc<Semaphore>,
    activation_failures: Arc<Mutex<Vec<RefusedActivation>>>,
    forced_retirements: Arc<Mutex<Vec<ForcedAccount>>>,
    retirements: Arc<Mutex<Vec<JoinedAccount>>>,
}

impl Accounts {
    fn new() -> Self {
        Self {
            hydrations_started: Arc::new(AtomicUsize::new(0)),
            hydration_releases: Arc::new(Semaphore::new(0)),
            retirements_completed: Arc::new(Semaphore::new(0)),
            activation_failures: Arc::new(Mutex::new(Vec::new())),
            forced_retirements: Arc::new(Mutex::new(Vec::new())),
            retirements: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type HydrationError = HydrationFailure;

    async fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> Result<Self::Behavior, Self::HydrationError> {
        match *id.get() {
            FIRST_ACCOUNT | SECOND_ACCOUNT => {
                let sequence = self.hydrations_started.fetch_add(1, Ordering::Release) + 1;
                match sequence {
                    1 | 2 => {
                        Arc::clone(&self.hydration_releases)
                            .acquire_owned()
                            .await
                            .expect("the test-owned hydration semaphore remains open")
                            .forget();
                    }
                    _ => {}
                }
                Ok(Account {
                    start: AccountStart::Ready,
                }
                .stop_on_shutdown())
            }
            HYDRATION_REFUSAL => Err(HydrationFailure::Unavailable),
            LAUNCH_REFUSAL => Ok(Account {
                start: AccountStart::Reject,
            }
            .stop_on_shutdown()),
            _ => Ok(Account {
                start: AccountStart::Ready,
            }
            .stop_on_shutdown()),
        }
    }

    fn activation_failed(
        &self,
        id: EntityId<Self::Id>,
        _: ActivationId,
        failure: AccountActivationFailure,
    ) {
        self.activation_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(RefusedActivation { id, failure });
    }

    fn admission_refused(&self, _: EntityId<Self::Id>, _: AdmissionFailure<u64>) {}

    fn forced_retirement(&self, id: &EntityId<Self::Id>, _: ActivationId, failure: DrainFailure) {
        self.forced_retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ForcedAccount { id: *id, failure });
    }

    fn retired(
        &self,
        id: &EntityId<Self::Id>,
        _: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        self.retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(JoinedAccount {
                id: *id,
                joined,
                report,
            });
        self.retirements_completed.add_permits(1);
    }
}

struct JoinedProfile {
    joined: Result<(), JoinError>,
    report: ActorRetirementReport,
}

struct Profiles {
    activity: ProfileActivity,
    retirement: Arc<Mutex<Option<JoinedProfile>>>,
}

impl Profiles {
    fn new() -> Self {
        Self {
            activity: ProfileActivity::default(),
            retirement: Arc::new(Mutex::new(None)),
        }
    }
}

impl EntityDefinition for Profiles {
    type Id = u64;
    type Behavior = StopOnShutdown<Profile>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn hydrate(&self, _: EntityId<Self::Id>) -> Result<Self::Behavior, Self::HydrationError> {
        Ok(Profile {
            activity: self.activity.clone(),
        }
        .stop_on_shutdown())
    }

    fn retired(
        &self,
        _: &EntityId<Self::Id>,
        _: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        *self
            .retirement
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(JoinedProfile { joined, report });
    }
}

/// The reply protocol of a caller that only sends.
type Silent = MessageProtocol<MailAddr, Never>;

fn capacity(hydrations: usize, residents: usize) -> EntityCapacity {
    EntityCapacity::new(
        NonZeroUsize::new(hydrations).expect("a non-zero hydration limit"),
        NonZeroUsize::new(residents).expect("a non-zero resident limit"),
    )
    .expect("valid entity capacity")
}

/// The family row of definition `D` and its position in declaration order.
fn settled_family<D: EntityDefinition>(report: &ShutdownReport, position: usize) -> &RetiredFamily {
    let family = &report.families()[position];
    assert_eq!(family.family(), core::any::type_name::<D>());
    let evidence = family
        .evidence::<D>()
        .expect("the family evidence is typed by its definition");
    assert!(evidence.disposal_failure().is_none());
    family
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one end-to-end journey asserts the complete native Entity composition law"
)]
async fn application_runs_two_native_entity_families() {
    let accounts = Accounts::new();
    let observed = accounts.clone();
    let profiles = Profiles::new();
    let profile_activity = profiles.activity.clone();
    let profile_retirement = Arc::clone(&profiles.retirement);
    let app = within(
        App::new()
            .actor(Root.stop_on_shutdown())
            .entity_family(accounts, DirectoryConfig::default(), capacity(1, 2))
            .entity_family(profiles, DirectoryConfig::default(), capacity(1, 1))
            .start(),
    )
    .await
    .expect("the application starts");
    let accounts = app.entities::<Accounts, _>();
    let profiles = app.entities::<Profiles, _>();
    let first = accounts.entity(FIRST_ACCOUNT);
    let second = accounts.entity(SECOND_ACCOUNT);
    let profile = profiles.entity(9);
    let root = app
        .actor::<StopOnShutdown<Root>, _>()
        .recipient()
        .expect("a single actor has an exact recipient");
    let caller = app
        .external::<Silent>()
        .expect("the application establishes one external actor");

    let release_hydrations = async {
        while observed.hydrations_started.load(Ordering::Acquire) < 1 {
            tokio::task::yield_now().await;
        }
        let first_peak = observed.hydrations_started.load(Ordering::Acquire);
        assert_eq!(first_peak, 1);
        observed.hydration_releases.add_permits(1);
        while observed.hydrations_started.load(Ordering::Acquire) < 2 {
            tokio::task::yield_now().await;
        }
        observed.hydration_releases.add_permits(1);
    };
    let (first_admission, second_admission, ()) = within(async {
        tokio::join!(
            caller.send(&first, 41),
            caller.send(&second, 43),
            release_hydrations,
        )
    })
    .await;
    require_admitted(first_admission, "first account");
    require_admitted(second_admission, "second account");
    let profile_admission = caller.send(&profile, 73).await;
    require_admitted(profile_admission, "profile");

    let capacity_refusal = caller.send(&accounts.entity(CAPACITY_REFUSAL), 47).await;
    assert_unavailable(capacity_refusal, 47);
    let first_passivation = accounts.passivate(&FIRST_ACCOUNT);
    assert_eq!(first_passivation, Passivation::Begun);
    let second_passivation = accounts.passivate(&SECOND_ACCOUNT);
    assert_eq!(second_passivation, Passivation::Begun);
    within(Arc::clone(&observed.retirements_completed).acquire_many_owned(2))
        .await
        .expect("both passivated accounts retire")
        .forget();
    let hydration_refusal = caller.send(&accounts.entity(HYDRATION_REFUSAL), 53).await;
    assert_unavailable(hydration_refusal, 53);
    let launch_refusal = caller.send(&accounts.entity(LAUNCH_REFUSAL), 59).await;
    assert_unavailable(launch_refusal, 59);
    let reactivation_admission = caller.send(&first, 61).await;
    require_admitted(reactivation_admission, "reactivated account");
    let forced = accounts.entity(FORCED_RETIREMENT);
    let stop_admission = caller.send(&forced, STOP_ACCOUNT).await;
    require_admitted(stop_admission, "stopping account");
    let forced_passivation = accounts.passivate(&FORCED_RETIREMENT);
    assert_eq!(forced_passivation, Passivation::Begun);
    within(Arc::clone(&observed.retirements_completed).acquire_owned())
        .await
        .expect("the forced account retirement completes")
        .forget();
    caller
        .send(&root, RootCommand::Admit(profile, 97))
        .await
        .expect("the actor-originated command enters the root mailbox");
    // The root stops in the action that admits its command to the profile.
    within(app.stopped()).await;

    let report = retired_clean(app).await;
    let [root] = report.actors() else {
        panic!("the application retires exactly its registered root");
    };
    assert_eq!(root.actor(), core::any::type_name::<StopOnShutdown<Root>>());
    assert_eq!(report.families().len(), 2);
    let account_family = settled_family::<Accounts>(&report, 0);
    let profile_family = settled_family::<Profiles>(&report, 1);
    let EntityShutdown::Settled {
        represented,
        entities,
    } = profile_family
        .evidence::<Profiles>()
        .expect("typed profile evidence")
        .shutdown()
    else {
        panic!("application family must settle");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &vec![EntityId::new(9)]);
    let EntityShutdown::Settled {
        represented,
        entities,
    } = account_family
        .evidence::<Accounts>()
        .expect("typed account evidence")
        .shutdown()
    else {
        panic!("application family must settle");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &vec![EntityId::new(FIRST_ACCOUNT)]);
    let profile_metrics = profile_family.metrics();
    let account_metrics = account_family.metrics();
    assert_eq!(profile_metrics.activations, 1);
    assert_eq!(account_metrics.activations, 4);
    assert_eq!(account_metrics.hydration_failures, 1);
    assert_eq!(account_metrics.launch_failures, 1);
    assert_eq!(account_metrics.capacity_refusals, 1);
    assert_eq!(account_metrics.forced_retirements, 1);
    assert_eq!(account_metrics.peak_hydrations, 1);
    assert_eq!(profile_metrics.residents, 0);
    assert_eq!(account_metrics.residents, 0);

    let JoinedProfile {
        joined,
        report: profile_report,
    } = profile_retirement
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .expect("the profile definition receives its exact retirement");
    assert!(joined.is_ok(), "the fenced profile joins: {joined:?}");
    assert_eq!(
        profile_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        profile_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    // The profile received the external and the actor-originated command,
    // and its one native child ran before retiring with it.
    assert_eq!(profile_activity.admissions.load(Ordering::SeqCst), 2);
    assert_eq!(profile_activity.workers_started.load(Ordering::SeqCst), 1);

    let failures = observed
        .activation_failures
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(failures.len(), 3);
    assert_eq!(failures[0].id, EntityId::new(CAPACITY_REFUSAL));
    assert!(matches!(
        &failures[0].failure,
        EntityActivationError::ResidentCapacity
    ));
    assert_eq!(failures[1].id, EntityId::new(HYDRATION_REFUSAL));
    assert!(matches!(
        &failures[1].failure,
        EntityActivationError::Hydration(HydrationFailure::Unavailable)
    ));
    assert_eq!(failures[2].id, EntityId::new(LAUNCH_REFUSAL));
    let EntityActivationError::Launch {
        phase,
        retirement_report,
        termination_notification,
    } = &failures[2].failure
    else {
        panic!("the started incarnation preserves its exact initialization rejection");
    };
    assert_eq!(*phase, LaunchPhase::InitializationRejected);
    assert_eq!(
        retirement_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        retirement_report.failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert!(termination_notification.is_ok());
    drop(failures);

    let forced = observed
        .forced_retirements
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(forced.len(), 1);
    assert_eq!(forced[0].id, EntityId::new(FORCED_RETIREMENT));
    assert_eq!(forced[0].failure.stage, DrainStage::FenceEnqueue);
    assert_eq!(forced[0].failure.outstanding_reservations, 0);
    drop(forced);

    let retirements = observed
        .retirements
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(retirements.len(), 4);
    for JoinedAccount { id, joined, report } in retirements.iter() {
        assert!(joined.is_ok(), "account {id:?} joins: {joined:?}");
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    }
    let mut retired_ids = retirements
        .iter()
        .map(|retirement| *retirement.id.get())
        .collect::<Vec<_>>();
    retired_ids.sort_unstable();
    assert_eq!(
        retired_ids,
        [
            FIRST_ACCOUNT,
            FIRST_ACCOUNT,
            SECOND_ACCOUNT,
            FORCED_RETIREMENT,
        ]
    );
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "the regression deliberately consumes the exact owned admission outcome"
)]
fn require_admitted(result: Result<(), AdmissionFailure<u64>>, target: &str) {
    match result {
        Ok(()) => {}
        Err(AdmissionFailure::Refused { command, reason }) => {
            panic!("the {target} command {command} was refused as {reason:?}")
        }
        Err(AdmissionFailure::ActivationIdsExhausted(command)) => {
            panic!("the {target} command {command} exhausted activation identities")
        }
        Err(AdmissionFailure::DispatchIdsExhausted(command)) => {
            panic!("the {target} command {command} exhausted dispatch identities")
        }
    }
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "the regression deliberately consumes the exact rejected command"
)]
fn assert_unavailable(result: Result<(), AdmissionFailure<u64>>, expected_command: u64) {
    let Err(AdmissionFailure::Refused { command, reason }) = result else {
        panic!("the activation must return its rejected command")
    };
    assert_eq!(command, expected_command);
    assert_eq!(reason, Refusal::Unavailable);
}
