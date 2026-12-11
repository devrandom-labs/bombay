//! Public remote consumer cohort. This first control validates its concrete actors and family.
use super::application_support::{retired, within};
use super::counter::{Counter, CounterMessage, CounterProcessed, CounterValue};
use super::ledger::{LedgerCommand, Receipts};
use actors::{ActorExports, CounterReport, Counters, Creator, Exports};
use bombay::actors::ActorExt;
use bombay::behavior::EstablishedRecipient;
use bombay::entity::{DirectoryConfig, EntityCapacity, EntityId, EntityMetrics, EntityShutdown};
use bombay::prelude::{App, StopOnShutdown};
use bombay::{
    ActorFailureAssessment, FamilyDeclarations, HasActor, RetirementAssessment, RunningApp,
};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

#[path = "node_exports/actors.rs"]
mod actors;

/// The exact recipient of the `Creator` this application registered.
fn creator_recipient<Actors, Families, Index>(
    application: &RunningApp<Actors, Families>,
) -> EstablishedRecipient<Creator>
where
    Actors: HasActor<StopOnShutdown<Creator>, Index>,
    Families: FamilyDeclarations,
{
    application
        .actor::<StopOnShutdown<Creator>, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient")
}

/// The exact recipient of the `Counter` this application registered.
fn counter_recipient<Actors, Families, Index>(
    application: &RunningApp<Actors, Families>,
) -> EstablishedRecipient<Counter>
where
    Actors: HasActor<StopOnShutdown<Counter>, Index>,
    Families: FamilyDeclarations,
{
    application
        .actor::<StopOnShutdown<Counter>, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient")
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one concrete child-proof, move-only command and nominal family fixture control"
)]
async fn combined_actor_exports_use_the_exact_family() {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let original = Box::<[u8]>::from([227, 229]);
    let application = within(
        App::new()
            .actor(Creator::default().stop_on_shutdown())
            .entity_family(
                Counters {
                    reports: Arc::clone(&reports),
                },
                DirectoryConfig::default(),
                EntityCapacity::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(2).unwrap())
                    .expect("valid entity capacity"),
            )
            .start(),
    )
    .await
    .expect("the concrete fixture starts");
    let creator = creator_recipient(&application);
    let mut exports = application.external::<Exports>().unwrap();
    let mut processed = application.external::<CounterProcessed>().unwrap();
    let mut values = application.external::<CounterValue>().unwrap();
    let mut receipts = application.external::<Receipts>().unwrap();
    exports
        .send(&creator, exports.recipient())
        .await
        .expect("the Creator admits its export request");
    let exported = exports
        .receive()
        .await
        .expect("the original child proof reply remains owned");
    let ActorExports {
        counter,
        sibling,
        ledger,
    } = &exported.message;
    assert_ne!(counter.recipient(), sibling.recipient());
    processed
        .send(
            &counter.recipient(),
            CounterMessage::IncrementAndReply {
                request_sequence: 233,
                reply_to: processed.recipient(),
            },
        )
        .await
        .expect("the first child admits its increment");
    let incremented = processed
        .receive()
        .await
        .expect("the actual target processed one correlated command");
    values
        .send(
            &counter.recipient(),
            CounterMessage::Read(values.recipient()),
        )
        .await
        .expect("the first child admits its read");
    let value = values
        .receive()
        .await
        .expect("the actual target returns its current state");
    values
        .send(
            &sibling.recipient(),
            CounterMessage::Read(values.recipient()),
        )
        .await
        .expect("the sibling admits its read");
    let sibling_value = values
        .receive()
        .await
        .expect("the independently live sibling returns its state");
    receipts
        .send(&ledger.recipient(), LedgerCommand::Append(original))
        .await
        .expect("the ledger child admits the move-only append");
    receipts
        .send(
            &ledger.recipient(),
            LedgerCommand::Read(receipts.recipient()),
        )
        .await
        .expect("the ledger child admits its terminal read");
    let ledger_reply = receipts
        .receive()
        .await
        .expect("the ledger returns before its actual terminal Read");
    let ledger_origin = receipts.address();
    let account = application.entities::<Counters, _>().entity(239);
    let mut family = application.external::<CounterProcessed>().unwrap();
    family
        .send(
            &account,
            CounterMessage::IncrementAndReply {
                request_sequence: 241,
                reply_to: family.recipient(),
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the concrete family admits its command"));
    let family_reply = family
        .receive()
        .await
        .expect("the actual hydrated family actor processes its command");
    drop(account);
    let report = retired(application).await;

    let [root] = report.actors() else {
        panic!("the Creator is the only registered actor");
    };
    assert_eq!(exported.from, root.address());
    assert_eq!(
        root.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        root.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(root.notifications().termination.is_ok());
    assert!(root.notifications().retirement.is_ok());
    assert_eq!(incremented.message.request_sequence, 233);
    assert_eq!((value.from, value.message), (incremented.from, 1));
    assert_ne!(sibling_value.from, value.from);
    assert_eq!(sibling_value.message, 0);
    assert_eq!(ledger_reply.message, [ledger_origin]);
    assert_eq!(family_reply.message.request_sequence, 241);
    assert_ne!(family_reply.from, value.from);

    let [retired_family] = report.families() else {
        panic!("the Counters family is the only declared family");
    };
    let evidence = retired_family
        .evidence::<Counters>()
        .expect("the exact family shutdown is acquired");
    let EntityShutdown::Settled {
        represented,
        entities,
    } = evidence.shutdown()
    else {
        panic!("the real nonempty family reaches its shutdown barrier");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &[EntityId::new(239)]);
    assert_eq!(
        evidence.metrics(),
        &EntityMetrics {
            activations: 1,
            hydration_failures: 0,
            launch_failures: 0,
            capacity_refusals: 0,
            forced_retirements: 0,
            peak_hydrations: 1,
            residents: 0
        }
    );
    assert!(evidence.disposal_failure().is_none());
    drop(report);
    let reports = Arc::try_unwrap(reports)
        .unwrap_or_else(|_| panic!("the joined family releases its definition"))
        .into_inner()
        .unwrap();
    let [CounterReport::Retired(id, _activation, joined, report)] = reports.as_slice() else {
        panic!("the exact one activated family actor publishes its native retirement");
    };
    assert_eq!(*id.get(), 239);
    assert!(joined.is_ok(), "the original Entity actor task joins");
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
}

#[path = "node_exports/consumer.rs"]
mod consumer;
