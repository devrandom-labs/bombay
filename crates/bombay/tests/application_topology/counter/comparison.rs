use super::{Counter, CounterMessage, CounterValue, counter_application};
use bombay::RetirementOutcome;
use bombay::behavior::{ClassifySettlement, Never, SettlementStatus};
use bombay::prelude::*;
use bombay::{
    ActorSpace, ApplicationParts, ApplicationTopology, CompletedWork, NativeHost, RootRegistration,
    Runtime,
};

struct CounterSpaces {
    counter: ActorSpace<Counter>,
}

impl NativeHost for CounterSpaces {
    type Runtime = Runtime;
    fn runtime(&self) -> &Self::Runtime {
        const RUNTIME: Runtime = Runtime::new();
        &RUNTIME
    }
}
impl RootRegistration<Counter> for CounterSpaces {
    fn root_space(&self) -> &ActorSpace<Counter> {
        &self.counter
    }
}
impl ApplicationTopology<StopOnShutdown<Counter>, ()> for CounterSpaces {
    type Descendants = Never;
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "keep generated leaf and manual counter custody comparison together"
)]
async fn generated_leaf_matches_manual_counter_custody() {
    let generated = Application::with_topology(
        Counter::new().stop_on_shutdown(),
        counter_application::Topology::new(),
    )
    .run_with(|application| async move {
        let mut client = application.client::<CounterValue>().unwrap();
        let increment = client.send(CounterMessage::Increment).await;
        let read = client.send(CounterMessage::Read(client.recipient())).await;
        let received = client.receive().await;
        let shutdown = application.shutdown();
        let termination = application.termination().await;
        (increment, read, received, shutdown, termination)
    })
    .await;
    let manual = Application::with_topology(
        Counter::new().stop_on_shutdown(),
        CounterSpaces {
            counter: ActorSpace::new(),
        },
    )
    .run_with(|application| async move {
        let mut client = application.client::<CounterValue>().unwrap();
        let increment = client.send(CounterMessage::Increment).await;
        let read = client.send(CounterMessage::Read(client.recipient())).await;
        let received = client.receive().await;
        let shutdown = application.shutdown();
        let termination = application.termination().await;
        (increment, read, received, shutdown, termination)
    })
    .await;
    // Both complete receiving products are acquired before any comparison.
    let ApplicationParts {
        disposition: generated_work,
        root_report: _root_report,
        root: generated_native,
        notifications: generated_notifications,
        families: (),
    } = generated
        .unwrap_or_else(|original| {
            drop(original);
            panic!("the generated explicit leaf starts");
        })
        .into_parts();
    let ApplicationParts {
        disposition: manual_work,
        root_report: _root_report,
        root: manual_native,
        notifications: manual_notifications,
        families: (),
    } = manual
        .unwrap_or_else(|original| {
            drop(original);
            panic!("the handwritten explicit leaf starts");
        })
        .into_parts();
    let CompletedWork {
        output: generated_originals,
        cleanup: generated_cleanup,
    } = generated_work
        .try_into_completed()
        .unwrap_or_else(|original| {
            drop(original);
            panic!("generated leaf work remains acquired");
        });
    let CompletedWork {
        output: manual_originals,
        cleanup: manual_cleanup,
    } = manual_work.try_into_completed().unwrap_or_else(|original| {
        drop(original);
        panic!("manual leaf work remains acquired");
    });
    let mut values = Vec::new();
    for (originals, cleanup, native, notifications) in [
        (
            generated_originals,
            generated_cleanup,
            generated_native,
            generated_notifications,
        ),
        (
            manual_originals,
            manual_cleanup,
            manual_native,
            manual_notifications,
        ),
    ] {
        let (increment, read, reply, shutdown, termination) = originals;
        let notifications = notifications.unwrap();
        let RootRetirement { origin, retirement } = native.unwrap();
        assert!(cleanup.is_ok());
        assert!(notifications.termination.is_ok());
        assert!(notifications.retirement.is_ok());
        assert!(increment.is_ok());
        assert!(read.is_ok());
        assert_eq!(shutdown, Ok(()));
        assert_eq!(termination, Ok(Exit::Normal));
        let reply = reply.expect("the ordered native Read must have an actual reply");
        assert_eq!(reply.from, origin.address());
        assert_eq!(reply.message, 1);
        inspect_counter_retirement(origin, retirement);
        values.push(reply.message);
    }
    assert_eq!(values, [1, 1]);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn inspect_counter_retirement(
    origin: RootOrigin<StopOnShutdown<Counter>>,
    retirement: ActorRetirement<StopOnShutdown<Counter>, Never, Vec<Never>>,
) {
    let ActorRetirement::Retained {
        custody,
        outcome:
            RetirementOutcome::Completed {
                settlements,
                completion,
                interpretation,
                source,
            },
    } = retirement
    else {
        panic!("both leaf roots retain the original completed Counter");
    };
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert_eq!(completion, Completion::Stopped);
    assert_eq!(settlements.settlement_status(), SettlementStatus::Accepted);
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert_eq!(custody.child_failures.as_slice(), []);
    assert!(custody.additional_failures.is_empty());
    assert!(custody.received_interpretation.is_none());
    assert!(custody.received_source.is_none());
    assert!(custody.source_index.is_none());
    assert!(custody.acquired_ingress.is_none());
    assert!(custody.retirement_failures.is_empty());
    assert!(custody.terminal_report.is_none());
    assert!(custody.capability_failures.is_empty());
    assert!(custody.unread_owner_cancellation.is_none());
    assert!(custody.control.is_empty());
    assert!(custody.user.is_empty());
    assert_eq!(custody.descendants.as_slice(), []);
    // Counter state is independently observed through its actual typed Read.
}
