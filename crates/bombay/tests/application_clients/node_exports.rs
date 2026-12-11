//! Public remote consumer cohort. This first control validates its concrete actors.
use super::application_support::{retired, within};
use super::counter::{Counter, CounterMessage, CounterProcessed, CounterValue};
use super::ledger::{LedgerCommand, Receipts};
use actors::{ActorExports, Creator, Exports};
use bombay::actors::ActorExt;
use bombay::behavior::EstablishedRecipient;
use bombay::prelude::{App, StopOnShutdown};
use bombay::{ActorFailureAssessment, HasActor, RetirementAssessment, RunningApp};

#[path = "node_exports/actors.rs"]
mod actors;

/// The exact recipient of the `Creator` this application registered.
fn creator_recipient<Actors, Store, Index>(
    application: &RunningApp<Actors, Store>,
) -> EstablishedRecipient<Creator>
where
    Actors: HasActor<StopOnShutdown<Creator>, Index>,
{
    application
        .actor::<StopOnShutdown<Creator>, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient")
}

/// The exact recipient of the `Counter` this application registered.
fn counter_recipient<Actors, Store, Index>(
    application: &RunningApp<Actors, Store>,
) -> EstablishedRecipient<Counter>
where
    Actors: HasActor<StopOnShutdown<Counter>, Index>,
{
    application
        .actor::<StopOnShutdown<Counter>, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient")
}

#[tokio::test(flavor = "current_thread")]
async fn combined_actor_exports_reach_their_exact_children() {
    let original = Box::<[u8]>::from([227, 229]);
    let application = within(
        App::new()
            .actor(Creator::default().stop_on_shutdown())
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
}

#[path = "node_exports/consumer.rs"]
mod consumer;
