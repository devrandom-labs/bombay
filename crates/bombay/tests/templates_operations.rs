mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::{retired, retired_clean, within};
use bombay::behavior::{Recipient, User, delegate_transition};
use bombay::operations::{
    ComponentHealth, Configuration, ConfigurationError, ConfigurationMessage, ConfigurationState,
    ConfigurationVersion, DependencyReadiness, Health, HealthMessage, HealthReport, HealthStatus,
    ObservationVersion, Readiness, ReadinessEvidence, ReadinessMessage, ReadinessReport,
    ReadinessStatus,
};
use bombay::prelude::{ActorEndpoint, ActorExt as _, App, Crash, MailAddr, Protocol, RunningApp};
use bombay::{ActorFailureAssessment, RetirementAssessment};
use templates::{Inbox, Route, admit, reply};

async fn started() -> RunningApp {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    app.ready()
        .await
        .expect("an application without registrations starts")
}

/// Retire the application and require its single launched template to retire clean.
async fn retired_template<P: Protocol<Addr = MailAddr>>(app: RunningApp, root: &ActorEndpoint<P>) {
    let report = retired_clean(app).await;
    let [template] = report.actors() else {
        panic!("the launched template is the application's only actor");
    };
    assert_eq!(template.address(), root.address());
}

/// Require the single launched template to have failed its own transition and
/// retire the application with that failure reported.
async fn retired_failed<P: Protocol<Addr = MailAddr>>(app: RunningApp, root: &ActorEndpoint<P>) {
    assert_eq!(within(root.termination()).await, Err(Crash::Failed));
    let report = retired(app).await;
    let [template] = report.actors() else {
        panic!("the launched template is the application's only actor");
    };
    assert_eq!(template.address(), root.address());
    assert_eq!(
        template.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        template.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[test]
fn stale_configuration_returns_the_candidate_and_retains_the_committed_version() {
    type Snapshot = ConfigurationState<&'static str>;
    let mut configuration = Configuration::<MailAddr, _, Recipient<Inbox<Snapshot>>>::new();
    let applied = delegate_transition(
        &mut configuration,
        User::new(
            MailAddr(41),
            ConfigurationMessage::Apply {
                version: ConfigurationVersion(2),
                value: "current",
            },
        ),
    );
    assert!(applied.is_ok());
    let Err(error) = delegate_transition(
        &mut configuration,
        User::new(
            MailAddr(41),
            ConfigurationMessage::Apply {
                version: ConfigurationVersion(1),
                value: "stale",
            },
        ),
    ) else {
        panic!("the older version must be rejected");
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
        configuration.state(),
        &ConfigurationState::Configured {
            version: ConfigurationVersion(2),
            value: "current",
        }
    );
}

#[tokio::test(flavor = "current_thread")]
async fn stale_configuration_fails_the_live_configuration_after_its_committed_reply() {
    type Snapshot = ConfigurationState<&'static str>;
    let root = Configuration::<MailAddr, _, Route<Snapshot>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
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
        retired_failed(app, &root).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn health_reports_the_worst_present_component_and_omits_removed_components() {
    type Snapshot = HealthReport<&'static str>;
    let root = Health::<MailAddr, _, Route<Snapshot>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Snapshot>>().expect("health client");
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
        retired_template(app, &root).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn degraded_dependency_clears_previously_granted_readiness() {
    type Snapshot = ReadinessReport<&'static str>;
    let root =
        Readiness::<MailAddr, _, Route<Snapshot>>::new(["storage", "network"]).stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Snapshot>>().expect("readiness client");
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
        retired_template(app, &root).await;
    })
    .await;
}
