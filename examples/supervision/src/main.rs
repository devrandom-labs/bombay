//! Run one supervisor through worker startup, replacement and shutdown.
//! The supervisor owns recovery; Application owns execution and cleanup.

mod worker;

use bombay::actors::ActorExt as _;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, Recovery, RecoveryPolicy, Strategy,
};
use bombay::worker::{OrderedRoles, RestartLimit, RestartRelease, StartupLimit};
use bombay::{Application, CompletedApplicationWork, WorkerFactory};
use core::time::Duration;
use tokio::sync::mpsc;
use worker::{WorkerCommand, WorkerRole, worker_submission};

bombay::topology! {
    supervisor_application {
        root { Proxy => proxy; }
        proxy { Worker => worker; }
        worker {}
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (ready, mut startups) = mpsc::channel(2);
    let roles = OrderedRoles::new(WorkerRole::Primary, []).expect("the worker role is unique");
    let initial_ready = ready.clone();
    let supervisor = roster::new(
        move |role| worker_submission(*role, &initial_ready),
        roles,
        roster::Config {
            startup: StartupLimit::new(1).expect("one worker has positive capacity"),
            recovery: Recovery::permanent(
                WorkerFactory::new(move |role| worker_submission(*role, &ready)),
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
    .build()
    .unwrap_or_else(|_| panic!("the worker is prepared"));

    let outcome = Application::with_topology(
        supervisor.stop_on_shutdown(),
        supervisor_application::Topology::new(),
    )
    .run_with(move |application| async move {
        let first = startups.recv().await.expect("first worker startup");
        println!("worker ready: {first:?}");
        let target = application.root().established_recipient();
        let mut caller = application.external().expect("the caller is established");
        caller
            .send(
                &target,
                FixedCommand::capability(WorkerRole::Primary, caller.recipient()),
            )
            .await
            .expect("capability query admitted");
        let reply = caller.receive().await.expect("worker capability");
        let CapabilityResult::Ready { proxy, .. } = reply.message else {
            panic!("the worker proxy is unavailable")
        };
        caller
            .send(&proxy, WorkerCommand::Stop)
            .await
            .expect("worker stop admitted");
        let replacement = startups.recv().await.expect("replacement worker startup");
        println!("replacement ready: {replacement:?}");
        caller
            .send(&target, FixedCommand::shutdown())
            .await
            .expect("supervisor shutdown admitted");
    })
    .await
    .unwrap_or_else(|_| panic!("the supervisor application starts"));
    let CompletedApplicationWork {
        output: (),
        retirement,
    } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the supervision work completes"));
    let report = retirement
        .root_report()
        .expect("the joined supervisor published its report");
    println!("actor retirement: {report:?}");
    // Execution already performed cleanup; these reports are optional inspection.
    println!(
        "cleanup: {:?}; notifications: {:?}",
        retirement.cleanup(),
        retirement.notifications()
    );
}
