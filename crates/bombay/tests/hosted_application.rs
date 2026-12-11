//! An application without registered actors runs an Entity family whose
//! definition implements only `hydrate`; every observer uses its default
//! discard policy.

mod application_support;

use application_support::{retired_clean, within};
use bombay::entity::{EntityId, EntityMetrics, EntityShutdown, RetirementMode};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};

const ACCOUNT_ID: u64 = 7;

mod account {
    include!("../../../examples/entity/src/account.rs");
}

mod accounts {
    include!("../../../examples/entity/src/accounts.rs");
}

use account::AccountCommand;
use accounts::Accounts;

#[tokio::test(flavor = "current_thread")]
async fn hosted_entity_with_default_hooks_reactivates_after_retirement() {
    let app = within(App::new().entities(Accounts).start())
        .await
        .expect("the application starts");
    let accounts = app.entities::<Accounts, _>();
    let account = accounts.entity(ACCOUNT_ID);

    let deposited = account
        .call(&app, |reply| AccountCommand::Deposit { amount: 40, reply })
        .await;
    assert_eq!(deposited.ok(), Some(40));
    let read = account.call(&app, AccountCommand::Balance).await;
    assert_eq!(read.ok(), Some(40));
    let retirement = accounts.retire_entity(&ACCOUNT_ID).await;
    assert_eq!(retirement, Ok(RetirementMode::Graceful));
    let replaced = account.call(&app, AccountCommand::Balance).await;
    assert_eq!(replaced.ok(), Some(0));
    let deposited = account
        .call(&app, |reply| AccountCommand::Deposit { amount: 2, reply })
        .await;
    assert_eq!(deposited.ok(), Some(2));

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    let [family] = report.families() else {
        panic!("the application retires exactly its one declared family");
    };
    assert_eq!(family.family(), core::any::type_name::<Accounts>());
    assert_eq!(
        family.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        family.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    let evidence = family
        .evidence::<Accounts>()
        .expect("the family evidence is typed by its definition");
    assert!(evidence.disposal_failure().is_none());
    let EntityShutdown::Settled {
        represented,
        entities,
    } = evidence.shutdown()
    else {
        panic!("the hosted family must settle");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &vec![EntityId::new(ACCOUNT_ID)]);
    let expected = EntityMetrics {
        activations: 2,
        hydration_failures: 0,
        launch_failures: 0,
        capacity_refusals: 0,
        forced_retirements: 0,
        peak_hydrations: 1,
        residents: 0,
    };
    assert_eq!(evidence.metrics(), &expected);
    assert_eq!(family.metrics(), &expected);
}

#[tokio::test(flavor = "current_thread")]
async fn an_application_without_actors_or_families_retires_clean() {
    let app = within(App::new().start())
        .await
        .expect("the empty application starts");

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    assert_eq!(report.families().len(), 0);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}
