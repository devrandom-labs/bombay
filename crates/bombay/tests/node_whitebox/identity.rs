//! Runtime text and checked actor addresses come from their existing owners.
use super::protocol::{EndpointRole, configuration, limits};
use super::{Counter, CounterMessage, counter::CounterValue};
use crate::actors::ActorExt;
use crate::address::MailAddr;
use crate::application::node::NodeHandle;
use crate::application::node::whitebox;
use crate::ports::identity::{DeploymentId, DeploymentMode, IdentityStartupError, NodeAid};
use crate::remote::{
    Attempt, CallbackExportInputs, Export, ExportError, ExportLimits, IdentityDeployment,
    NodeParts, RefusalRetention, submission,
};
use crate::remote::{NodeRun, NodeWork};
use crate::{App, RunningApp};
use crate::{RetirementAssessment, TrySendError};
use behavior_actors::StopOnShutdown;
use std::cell::Cell;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_identity_matches_its_owner_before_and_after_close() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let address = "tls/localhost:0".to_owned();
        let mut first = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(configuration(&address, &EndpointRole::Receiver))
            .await
            .unwrap_or_else(|_| panic!("actual first Node opens"));
        let address = "tls/localhost:0".to_owned();
        let mut second = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(configuration(&address, &EndpointRole::Receiver))
            .await
            .unwrap_or_else(|_| panic!("actual second Node opens"));
        let first_owner = first.session.raw_session().zid().to_string();
        let second_owner = second.session.raw_session().zid().to_string();
        let first_id = first.runtime_id();
        let second_id = second.runtime_id();
        let first_closed = first.close().await;
        let second_closed = second.close().await;
        let first_after_close = first.runtime_id();
        let second_after_close = second.runtime_id();
        first_closed.expect("actual first connection close");
        second_closed.expect("actual second connection close");
        assert_eq!(first_id, first_owner);
        assert_eq!(second_id, second_owner);
        assert_ne!(first_id, second_id);
        assert_eq!(first_after_close, first_owner);
        assert_eq!(second_after_close, second_owner);
    })
    .await
    .expect("finite identity projection and both native closes");
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "single end-to-end nested application address collision and custody check"
)]
async fn checked_actor_address_refuses_numeric_collision_and_reply_endpoint() {
    let outcome = tokio::time::timeout(Duration::from_secs(10), async {
        whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(
            App::new().actor(Counter::new().stop_on_shutdown()),
            |first: NodeHandle<StopOnShutdown<Counter>>| async move {
                let foreign = first.root().established_recipient();
                let first_address = first.root().address();
                let second = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(
                    App::new().actor(Counter::new().stop_on_shutdown()),
                    |second: NodeHandle<StopOnShutdown<Counter>>| async move {
                        let target = second.root().established_recipient();
                        let address = second.root().address();
                        let external = second
                            .external::<CounterValue>()
                            .expect("actual reply endpoint in the same allocation namespace");
                        let own = second.actor_address(&target);
                        let foreign = second.actor_address(&foreign);
                        let reply = second.actor_address(&external.recipient());
                        let shutdown = second.shutdown();
                        let retirement = second.retirement().await;
                        let after_retirement = second.actor_address(&target);
                        (
                            address,
                            own,
                            after_retirement,
                            foreign,
                            reply,
                            shutdown,
                            retirement,
                        )
                    },
                )
                .await
                .unwrap_or_else(|_| panic!("the second actual host accepts execution"));
                let shutdown = first.shutdown();
                let retirement = first.retirement().await;
                (first_address, second, shutdown, retirement)
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the first actual host accepts execution"))
    })
    .await
    .expect("both actual applications join without a timing delay");
    let NodeRun {
        work,
        shutdown: shutdown_report,
    } = outcome;
    let shutdown_report = shutdown_report.expect("the application joins every registered actor");
    let first_native = whitebox::root(&shutdown_report);
    let first_report = Some(first_native.retirement());
    let first_notifications = first_native.notifications();
    let NodeWork::Completed((first_address, second, first_shutdown, first_retirement)) = work
    else {
        panic!("first actual Work completes")
    };
    let NodeRun {
        work,
        shutdown: shutdown_report,
    } = second;
    let shutdown_report = shutdown_report.expect("the application joins every registered actor");
    let second_native = whitebox::root(&shutdown_report);
    let second_report = Some(second_native.retirement());
    let second_notifications = second_native.notifications();
    let NodeWork::Completed((
        second_address,
        own,
        after_retirement,
        foreign,
        reply,
        second_shutdown,
        second_retirement,
    )) = work
    else {
        panic!("second actual Work completes")
    };
    let first_origin = first_native;
    let second_origin = second_native;
    first_notifications
        .termination
        .as_ref()
        .expect("first termination publication");
    first_notifications
        .retirement
        .as_ref()
        .expect("first joined retirement publication");
    second_notifications
        .termination
        .as_ref()
        .expect("second termination publication");
    second_notifications
        .retirement
        .as_ref()
        .expect("second joined retirement publication");
    let actual_first = first_origin.address();
    let actual_second = second_origin.address();
    whitebox::assert_clean(first_origin);
    whitebox::assert_clean(second_origin);
    assert_eq!(first_report, Some(first_retirement));
    assert_eq!(second_report, Some(second_retirement));
    assert_eq!(
        first_retirement.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        second_retirement.retirement(),
        RetirementAssessment::Established
    );
    assert!(first_shutdown.is_ok() && second_shutdown.is_ok());
    assert_eq!(first_address, actual_first);
    assert_eq!(second_address, actual_second);
    assert_eq!(actual_first, actual_second);
    let own = own.unwrap_or_else(|_| panic!("actual associated root address"));
    let after_retirement =
        after_retirement.unwrap_or_else(|_| panic!("association survives actual actor retirement"));
    assert_eq!(own, actual_second);
    assert_eq!(after_retirement, actual_second);
    assert!(matches!(foreign, Err(ExportError::UnownedTarget)));
    assert!(matches!(reply, Err(ExportError::UnownedTarget)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identity_node_owns_the_actual_fresh_runtime() {
    let deployment = IdentityDeployment {
        mode: DeploymentMode::ExplicitTest,
        deployment: DeploymentId::try_from(Box::<str>::from("warehouse")).unwrap(),
        host: "EGxpc3RlbmVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<NodeAid>()
            .unwrap(),
        replay_sessions: NonZeroUsize::MIN,
    };
    let configuration = configuration("tls/localhost:0", &EndpointRole::Receiver);
    let mut node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_identity_node(configuration, deployment)
        .await
        .unwrap();
    assert_eq!(
        node.identity.as_ref().unwrap().runtime().as_str(),
        node.session.raw_session().zid().to_string()
    );
    let closed = node.close().await;
    closed.expect("the native session closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_node_refuses_legacy_export_before_work_or_native_declaration() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let deployment = IdentityDeployment {
            mode: DeploymentMode::ExplicitTest,
            deployment: DeploymentId::try_from(Box::<str>::from("warehouse")).unwrap(),
            host: "EGxpc3RlbmVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<NodeAid>()
                .unwrap(),
            replay_sessions: NonZeroUsize::MIN,
        };
        let node = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_identity_node(
                configuration("tls/localhost:0", &EndpointRole::Receiver),
                deployment,
            )
            .await
            .unwrap();
        let export = Export::new(
            CallbackExportInputs {
                key: "bombay/legacy-startup".to_owned(),
                limits: ExportLimits {
                    refusals: RefusalRetention::Retain,
                    queued_queries: NonZeroUsize::MIN,
                    retained_queries: NonZeroUsize::MIN,
                    retained_requests: NonZeroUsize::MIN,
                    diagnostics: NonZeroUsize::MIN,
                },
                json_limits: limits(),
                decode: |_: &[u8]| Ok::<_, Infallible>(()),
                verify: async |_: &[u8], _: &[u8]| Ok::<_, Infallible>(()),
                protect: async |_: &[u8], (): &()| Ok::<_, Infallible>(Box::default()),
                same_request: |(): &(), (): &()| true,
                current_request: |(): &(), _: &str, _: MailAddr| Ok::<_, Infallible>(()),
                current_reply: |(): &(), _: &str, _: MailAddr| Ok::<_, Infallible>(()),
            },
            submission(
                |()| Ok::<_, ()>(|| CounterMessage::Increment),
                |(): &(), _: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                    Ok::<_, Infallible>(b"{}".to_vec().into_boxed_slice())
                },
            ),
        );
        let mut node = node
            .exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async |application| {
                Ok::<_, Infallible>(application.root().established_recipient())
            });
        let invocations = Cell::new(0);
        let outcome = node
            .run_with(async |_: &RunningApp<_, _>| {
                invocations.set(invocations.get() + 1);
            })
            .await
            .unwrap();
        assert_eq!(invocations.get(), 0);
        assert!(matches!(outcome.work, NodeWork::NotInvoked(_)));
        assert_eq!(
            node.identity_startup(),
            Some(&Err(IdentityStartupError::EndpointMode))
        );
        let NodeParts {
            exports: export,
            binding: _,
            close,
            ..
        } = node.into_parts().unwrap();
        close.expect("the native session closes");
        let (_, _, declaration, _, _, requests) = export.into_parts();
        assert!(declaration.is_none());
        assert!(requests.is_empty());
    })
    .await
    .expect("the refused Node joins normal cleanup");
}
