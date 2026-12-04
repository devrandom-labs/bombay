//! A rootless hosted application runs an Entity family whose definition
//! implements only `hydrate`; every observer uses its default discard policy.

use bombay::actors::ActorExt;
use bombay::behavior::{Behavior, Never};
use bombay::entity::{EntityDefinition, EntityId, EntityMetrics, EntityShutdown, RetirementMode};
use bombay::prelude::{Completion, MailAddr, StopOnShutdown};
use bombay::{
    ActorFailureAssessment, ActorRetirement, ActorSpace, Application, ApplicationParts,
    CompletedApplicationWork, Hosted, HostedRoot, RetirementAssessment, RetirementOutcome,
    RootOrigin,
};

const ACCOUNT_ID: u64 = 7;

mod account {
    include!("../../../examples/entity/src/account.rs");
}

use account::{Account, AccountCommand};

type AccountProtocol = <StopOnShutdown<Account> as Behavior>::Protocol;

struct Accounts;

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type Hosts = Hosted<ActorSpace<AccountProtocol>>;
    type HydrationError = Never;
    type Terminal = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "hydration work begins when the native port polls its future"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Account { balance: 0 }.stop_on_shutdown())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AccountsRole;

type HostedRootRetirement = ActorRetirement<StopOnShutdown<HostedRoot>, Never, Vec<Never>>;

fn assert_root_stopped(
    origin: RootOrigin<StopOnShutdown<HostedRoot>>,
    retirement: &HostedRootRetirement,
) {
    let ActorRetirement::Retained {
        outcome: RetirementOutcome::Completed { completion, .. },
        ..
    } = retirement
    else {
        panic!("the hosted root must stop normally");
    };
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert_eq!(*completion, Completion::Stopped);
}

#[tokio::test(flavor = "current_thread")]
async fn hosted_entity_with_default_hooks_reactivates_after_retirement() {
    let outcome = Application::hosted()
        .entities(AccountsRole, Accounts)
        .run_with(|application| async move {
            let caller = application
                .sender_to(application.entities(AccountsRole).entity(ACCOUNT_ID))
                .unwrap_or_else(|_| panic!("the account sender is established"));
            caller
                .send(AccountCommand::Deposit(40))
                .await
                .expect("the first incarnation accepts its command");
            let retirement = application.retire_entity(AccountsRole, &ACCOUNT_ID).await;
            assert_eq!(retirement, Ok(RetirementMode::Graceful));
            caller
                .send(AccountCommand::Deposit(2))
                .await
                .expect("the same stable reference activates a replacement");
            let shutdown = application.shutdown();
            assert_eq!(shutdown, Ok(()));
        })
        .await
        .unwrap_or_else(|_| panic!("the hosted application starts"));
    let CompletedApplicationWork {
        output: (),
        retirement,
    } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the hosted work completes"));
    let ApplicationParts {
        disposition,
        root_report,
        root,
        notifications,
        families: (family, ()),
    } = retirement.into_parts();

    assert!(disposition.is_ok(), "the hosted cleanup succeeds");
    let notifications = notifications.expect("both root notifications are transferred");
    notifications
        .termination
        .expect("the root termination notification succeeds");
    notifications
        .retirement
        .expect("the root retirement notification succeeds");
    let root_report = root_report.expect("the root report is acquired");
    assert_eq!(root_report.retirement(), RetirementAssessment::Established);
    assert_eq!(
        root_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    let (origin, root_retirement) = root.expect("the hosted root retirement is acquired");
    assert_root_stopped(origin, &root_retirement);

    let (AccountsRole, family) = family.expect("the account family retirement is acquired");
    let (shutdown, metrics, disposal_failure) = family.into_parts();
    assert!(disposal_failure.is_none());
    let EntityShutdown::Settled {
        represented,
        entities,
    } = shutdown
    else {
        panic!("the hosted family must settle");
    };
    assert_eq!(represented, 1);
    assert_eq!(entities, vec![EntityId::new(ACCOUNT_ID)]);
    assert_eq!(
        metrics,
        EntityMetrics {
            activations: 2,
            hydration_failures: 0,
            launch_failures: 0,
            capacity_refusals: 0,
            forced_retirements: 0,
            peak_hydrations: 1,
            residents: 0,
        }
    );
}

#[tokio::test(flavor = "current_thread")]
async fn hosted_application_without_spaces_stops_on_shutdown() {
    let outcome = Application::<_, Hosted<()>>::hosted()
        .run_with(|application| async move { application.shutdown() })
        .await
        .unwrap_or_else(|_| panic!("the empty hosted application starts"));
    let CompletedApplicationWork { output, retirement } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the empty hosted work completes"));
    assert_eq!(output, Ok(()));
    let ApplicationParts {
        disposition,
        root_report,
        root,
        notifications,
        families: (),
    } = retirement.into_parts();
    assert!(disposition.is_ok(), "the empty hosted cleanup succeeds");
    let notifications = notifications.expect("both root notifications are transferred");
    notifications
        .termination
        .expect("the root termination notification succeeds");
    notifications
        .retirement
        .expect("the root retirement notification succeeds");
    let root_report = root_report.expect("the root report is acquired");
    assert_eq!(root_report.retirement(), RetirementAssessment::Established);
    assert_eq!(
        root_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    let (origin, root_retirement) = root.expect("the hosted root retirement is acquired");
    assert_root_stopped(origin, &root_retirement);
}

#[test]
fn hosted_root_stays_private_and_unroutable() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/hosted_root_is_not_logically_hosted.rs");
    cases.compile_fail("tests/compile/fail/hosted_root_has_private_construction.rs");
}
