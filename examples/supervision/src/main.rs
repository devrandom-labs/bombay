//! Quote a price through one stable recipient before and after its worker fails.
//! The supervisor owns recovery; Application owns execution and cleanup.

mod worker;

use bombay::actors::ActorExt as _;
use bombay::behavior::{EstablishedRecipient, MessageProtocol};
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::MailAddr;
use bombay::supervisor::roster::{
    self, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent, Recovery,
    RecoveryPolicy, Strategy,
};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use bombay::{ApplicationScope, CompletedApplicationWork, ExternalActor, WorkerFactory};
use core::time::Duration;
use worker::{Quotes, Worker, WorkerCommand, WorkerRole};

type Lifecycle = MessageProtocol<MailAddr, FixedLifecycle<WorkerRole, Worker, ImmediateStartup>>;

bombay::topology! {
    supervisor_application {
        root { Proxy => proxy; }
        proxy { Worker => worker; }
        worker {}
    }
}

/// Ask the worker behind `proxy` for its price.
async fn quote(customer: &mut ExternalActor<Quotes>, proxy: &EstablishedRecipient<Worker>) -> u64 {
    customer
        .send(proxy, WorkerCommand::Quote(customer.recipient()))
        .await
        .expect("quote admitted");
    customer.receive().await.expect("worker quote").message
}

/// Wait for the role's next ready worker and return the proxy in front of it.
async fn ready(lifecycle: &mut ExternalActor<Lifecycle>) -> EstablishedRecipient<Worker> {
    loop {
        let change = lifecycle.receive().await.expect("a lifecycle change");
        match change.message.event() {
            FixedLifecycleEvent::Started { proxy, .. }
            | FixedLifecycleEvent::Restarted { proxy, .. } => return proxy.recipient(),
            FixedLifecycleEvent::WorkerStoppedAfterAdmission { stopped, .. } => {
                println!("worker stopped: {:?}", stopped.outcome);
            }
            _ => panic!("the role keeps one worker"),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle observer");
    let supervisor = roster::new(
        |_: &WorkerRole| WorkerSubmission::immediate(Worker { price: 18 }),
        OrderedRoles::new(WorkerRole::Primary, []).expect("the worker role is unique"),
        roster::Config {
            startup: StartupLimit::new(1).expect("one worker has positive capacity"),
            recovery: Recovery::permanent(
                // The replacement quotes another price, so the output names which worker answered.
                WorkerFactory::new(|_: &WorkerRole| {
                    WorkerSubmission::immediate(Worker { price: 21 })
                }),
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .publish_lifecycle(lifecycle.recipient())
    .build()
    .unwrap_or_else(|_| panic!("the worker is prepared"));

    let outcome = scope
        .with_topology(
            supervisor.stop_on_shutdown(),
            supervisor_application::Topology::new(),
        )
        .run_with(move |application| async move {
            let proxy = ready(&mut lifecycle).await;
            let mut customer = application.external::<Quotes>().expect("a customer");
            let first = quote(&mut customer, &proxy).await;
            println!("quote before the failure: {first}");

            customer
                .send(&proxy, WorkerCommand::Fail)
                .await
                .expect("worker failure admitted");
            let replacement = ready(&mut lifecycle).await;
            // One proxy fronts every worker of the role, so the first recipient still serves.
            assert_eq!(replacement, proxy);
            let second = quote(&mut customer, &proxy).await;
            println!("quote after the restart: {second}");
            let supervisor = application.root().established_recipient();
            customer
                .send(&supervisor, FixedCommand::shutdown())
                .await
                .expect("supervisor shutdown admitted");
        })
        .await
        .unwrap_or_else(|_| panic!("the supervisor application starts"));
    let CompletedApplicationWork { retirement, .. } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the supervision work completes"));
    // Execution already performed cleanup; this report is optional inspection.
    let report = retirement.root_report().expect("supervisor report");
    println!("actor retirement: {report:?}");
}
