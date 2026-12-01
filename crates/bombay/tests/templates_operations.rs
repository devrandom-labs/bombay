use bombay::behavior::BehaviorBase as _;
use bombay::operations::{
    ComponentHealth, Configuration, ConfigurationError, ConfigurationMessage, ConfigurationState,
    ConfigurationVersion, DependencyReadiness, Health, HealthMessage, HealthReport, HealthStatus,
    ObservationVersion, Readiness, ReadinessEvidence, ReadinessMessage, ReadinessReport,
    ReadinessStatus,
};
use bombay::prelude::{ActorExt as _, Application, MailAddr};
use bombay::{ActorRetirement, RetirementOutcome};

mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::assert_completed;
use templates::{Inbox, Route, admit, joined, reply};

#[tokio::test(flavor = "current_thread")]
async fn stale_configuration_returns_the_candidate_and_retains_the_committed_version() {
    type Snapshot = ConfigurationState<&'static str>;
    let root = Configuration::<MailAddr, _, Route<Snapshot>>::new().stop_on_shutdown();
    let run = Application::new(root).run_with(|application| async move {
        let target = application.root().established_recipient();
        let mut caller = application
            .external::<Inbox<Snapshot>>()
            .expect("configuration client");
        admit(
            &caller,
            &target,
            ConfigurationMessage::Apply {
                version: ConfigurationVersion(2),
                value: "current",
            },
        )
        .await;
        admit(
            &caller,
            &target,
            ConfigurationMessage::Query {
                reply_to: caller.recipient(),
            },
        )
        .await;
        let configured = reply(&mut caller).await;
        assert_eq!(
            configured,
            ConfigurationState::Configured {
                version: ConfigurationVersion(2),
                value: "current",
            }
        );
        admit(
            &caller,
            &target,
            ConfigurationMessage::Apply {
                version: ConfigurationVersion(1),
                value: "stale",
            },
        )
        .await;
        let termination = application.termination().await;
        assert!(
            termination.is_err(),
            "a rejected transition stops this root"
        );
    });
    let ((), (_, retirement)) = joined(run).await;

    let ActorRetirement::Retained {
        custody,
        outcome: RetirementOutcome::BehaviorFailed { error, .. },
    } = retirement
    else {
        panic!("the runtime must return the typed configuration rejection");
    };
    assert_eq!(
        error,
        ConfigurationError::Stale {
            proposed: ConfigurationVersion(1),
            current: ConfigurationVersion(2),
            value: "stale",
        }
    );
    assert_eq!(
        custody.behavior.base().state(),
        &ConfigurationState::Configured {
            version: ConfigurationVersion(2),
            value: "current",
        }
    );
}

#[tokio::test(flavor = "current_thread")]
async fn health_reports_the_worst_present_component_and_omits_removed_components() {
    type Snapshot = HealthReport<&'static str>;
    let root = Health::<MailAddr, _, Route<Snapshot>>::new().stop_on_shutdown();
    let run = Application::new(root).run_with(|application| async move {
        let target = application.root().established_recipient();
        let mut caller = application
            .external::<Inbox<Snapshot>>()
            .expect("health client");
        for (component, status) in [
            ("storage", HealthStatus::Healthy),
            ("network", HealthStatus::Degraded),
        ] {
            admit(
                &caller,
                &target,
                HealthMessage::Observe {
                    component,
                    version: ObservationVersion(1),
                    status,
                },
            )
            .await;
        }
        let query = caller.recipient();
        admit(
            &caller,
            &target,
            HealthMessage::Query {
                reply_to: query.clone(),
            },
        )
        .await;
        let degraded = reply(&mut caller).await;
        assert_eq!(degraded.overall(), HealthStatus::Degraded);
        assert_eq!(
            degraded.components,
            [
                ComponentHealth {
                    component: "storage",
                    version: ObservationVersion(1),
                    status: HealthStatus::Healthy
                },
                ComponentHealth {
                    component: "network",
                    version: ObservationVersion(1),
                    status: HealthStatus::Degraded
                },
            ]
        );

        admit(
            &caller,
            &target,
            HealthMessage::Remove {
                component: "network",
                version: ObservationVersion(2),
            },
        )
        .await;
        admit(&caller, &target, HealthMessage::Query { reply_to: query }).await;
        let healthy = reply(&mut caller).await;
        assert_eq!(healthy.overall(), HealthStatus::Healthy);
        assert_eq!(
            healthy.components,
            [ComponentHealth {
                component: "storage",
                version: ObservationVersion(1),
                status: HealthStatus::Healthy
            },]
        );
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
    });
    let ((), terminal) = joined(run).await;
    assert_completed(terminal, None);
}

#[tokio::test(flavor = "current_thread")]
async fn degraded_dependency_clears_previously_granted_readiness() {
    type Snapshot = ReadinessReport<&'static str>;
    let root =
        Readiness::<MailAddr, _, Route<Snapshot>>::new(["storage", "network"]).stop_on_shutdown();
    let run = Application::new(root).run_with(|application| async move {
        let target = application.root().established_recipient();
        let mut caller = application
            .external::<Inbox<Snapshot>>()
            .expect("readiness client");
        let query = caller.recipient();
        admit(
            &caller,
            &target,
            ReadinessMessage::Query {
                reply_to: query.clone(),
            },
        )
        .await;
        let initial = reply(&mut caller).await;
        assert!(!initial.ready());

        for dependency in ["storage", "network"] {
            admit(
                &caller,
                &target,
                ReadinessMessage::Observe {
                    dependency,
                    version: ObservationVersion(1),
                    status: ReadinessStatus::Ready,
                },
            )
            .await;
        }
        admit(
            &caller,
            &target,
            ReadinessMessage::Query {
                reply_to: query.clone(),
            },
        )
        .await;
        let ready = reply(&mut caller).await;
        assert!(ready.ready());

        admit(
            &caller,
            &target,
            ReadinessMessage::Observe {
                dependency: "network",
                version: ObservationVersion(2),
                status: ReadinessStatus::NotReady,
            },
        )
        .await;
        admit(
            &caller,
            &target,
            ReadinessMessage::Query { reply_to: query },
        )
        .await;
        let degraded = reply(&mut caller).await;
        assert!(!degraded.ready());
        assert_eq!(
            degraded.dependencies,
            [
                DependencyReadiness {
                    dependency: "storage",
                    evidence: ReadinessEvidence::Observed {
                        version: ObservationVersion(1),
                        status: ReadinessStatus::Ready,
                    },
                },
                DependencyReadiness {
                    dependency: "network",
                    evidence: ReadinessEvidence::Observed {
                        version: ObservationVersion(2),
                        status: ReadinessStatus::NotReady,
                    },
                },
            ]
        );
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
    });
    let ((), terminal) = joined(run).await;
    assert_completed(terminal, None);
}
