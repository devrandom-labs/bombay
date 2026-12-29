//! Source-backed supervisor startup, replacement and complete retirement laws.
//! The supervisor owns recovery policy; Bombay interprets its typed actions.

mod application_support;
use application_support::{retired_clean, within};
use bombay::{ActorNotificationReceipts, App};
use core::time::Duration;

use bombay::WorkerFactory;
use bombay::actors::ActorExt as _;
use bombay::behavior::MessageProtocol;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{Exit, MailAddr};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, Recovery, RecoveryPolicy, Strategy,
};
use bombay::worker::{OrderedRoles, RestartLimit, RestartRelease, StartupLimit};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

#[path = "supervision/restart.rs"]
mod restart;
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[path = "application_support/templates.rs"]
mod templates;
#[path = "supervision/worker.rs"]
mod worker;
use worker::{Worker, WorkerCommand, WorkerRole, worker_submission};

type Capability = MessageProtocol<MailAddr, CapabilityResult<WorkerRole, Worker>>;

#[tokio::test]
async fn supervisor_replaces_worker_and_preserves_complete_retirement() {
    let (activated, mut activations) = mpsc::channel(2);
    let supervisor = {
        let roles =
            OrderedRoles::new(WorkerRole::Primary, []).expect("the one-role roster is distinct");
        let initial_activated = activated.clone();
        roster::new(
            move |role: &WorkerRole| worker_submission(*role, &initial_activated),
            roles,
            roster::Config {
                startup: StartupLimit::new(1).expect("one worker fits the activation policy"),
                recovery: Recovery::permanent(
                    WorkerFactory::new(move |role| worker_submission(*role, &activated)),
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
        .unwrap_or_else(|_| panic!("the declared worker is prepared"))
    };
    let app = App::begin().open().await.expect("the application starts");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(supervisor.stop_on_shutdown())
        .await
        .expect("the supervisor launches");
    let first = within(activations.recv())
        .await
        .expect("the first activation has a role");
    assert_eq!(first, WorkerRole::Primary);

    let supervisor = root.established_recipient();
    let mut caller = app
        .external::<Capability>()
        .expect("the capability caller is established");
    caller
        .send(
            &supervisor,
            FixedCommand::capability(WorkerRole::Primary, caller.recipient()),
        )
        .await
        .expect("the supervisor accepts the capability query");
    let reply = within(caller.receive())
        .await
        .expect("the primary capability is returned");
    let CapabilityResult::Ready { role, proxy } = reply.message else {
        panic!("the primary proxy is ready")
    };
    assert_eq!(role, WorkerRole::Primary);
    caller
        .send(&proxy, WorkerCommand::Stop)
        .await
        .expect("the first worker accepts its stop command");

    let replacement = within(activations.recv())
        .await
        .expect("the replacement activation has a role");
    assert_eq!(replacement, WorkerRole::Primary);
    caller
        .send(&supervisor, FixedCommand::shutdown())
        .await
        .expect("the supervisor accepts shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));

    let report = retired_clean(app).await;
    let [retired] = report.actors() else {
        panic!("the application launched exactly the supervisor");
    };
    assert_eq!(retired.address(), root.address());
    assert!(matches!(
        retired.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    // Exactly two worker incarnations ever activated, and the retired
    // supervisor released both activation observers.
    assert_eq!(activations.try_recv(), Err(TryRecvError::Disconnected));
}

mod tests {
    use super::{WorkerFactory, WorkerRole, worker_submission};
    use bombay::behavior::{CreationKind, Step};
    use bombay::diagnostic::DiagnosticDisposition;
    use bombay::lifecycle::ActorDrainPolicy;
    use bombay::prelude::Activate as _;
    use bombay::proxy::ProxyPhase;
    use bombay::supervisor::roster::{self, FailureReaction, Recovery, RecoveryPolicy, Strategy};
    use bombay::worker::{OrderedRoles, RestartLimit, RestartRelease, StartupLimit};
    use core::time::Duration;
    use tokio::sync::mpsc;

    #[test]
    fn fixed_supervisor_initialization_preserves_role_and_correlation() {
        let (activated, _) = mpsc::channel(2);
        let supervisor = {
            let roles = OrderedRoles::new(WorkerRole::Primary, [])
                .expect("the one-role roster is distinct");
            let initial_activated = activated.clone();
            roster::new(
                move |role: &WorkerRole| worker_submission(*role, &initial_activated),
                roles,
                roster::Config {
                    startup: StartupLimit::new(1).expect("one worker fits the activation policy"),
                    recovery: Recovery::permanent(
                        WorkerFactory::new(move |role| worker_submission(*role, &activated)),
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
            .unwrap_or_else(|_| panic!("the declared worker is prepared"))
        };
        let initialized = supervisor
            .initialize()
            .unwrap_or_else(|_| panic!("the fixed supervisor initializes its stable proxy"));
        assert_eq!(initialized.actions.creates.len(), 1);
        let proxy = initialized
            .actions
            .creates
            .iter()
            .next()
            .expect("the primary role owns one stable proxy");
        let creation = proxy.id();
        assert_eq!(proxy.kind(), CreationKind::Birth);
        assert_eq!(proxy.child().phase(), ProxyPhase::Dormant);
        assert_eq!(initialized.actions.sends.proxy_observations.len(), 1);
        assert_eq!(
            initialized.actions.sends.proxy_observations[0].child,
            creation
        );
        assert_eq!(initialized.actions.become_, Step::Continue);
    }
}
