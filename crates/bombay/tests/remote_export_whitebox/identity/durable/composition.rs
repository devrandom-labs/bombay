use core::convert::Infallible;
use core::future::Future;
use core::pin::Pin;

use super::super::super::super::super::{
    Attempt, Export, ExportError, IdentityExportConfig, SubmissionPermission, submission,
};
use crate::application::StartupError;
use crate::application::node::whitebox;
use crate::remote::{NodeExecutionRefusal, NodeRun, NodeWork};
use crate::{App, FamilyDeclarations, RunningApp, TrySendError};
use behavior_actors::StopOnShutdown;

use super::super::{Counter, CounterMessage, SUBMITTED};
use super::CHANGE;
use super::{
    Action, ActorExt, ActorName, BTreeSet, Cell, Codec, DEADLINE, DeploymentMode, DurableEntity,
    DurableExport, DurableRequest, ENTITY, EndpointRole, Envelope, GrantRoute, Identity,
    IdentityDeployment, Mutex, Never, NonZeroUsize, Policy, ProtocolName, Provider, Record,
    RefCell, RuntimeSessionId, Seed, TenantId, VerifiedEvidence, alternate_controller, command,
    configuration, durable_reply, encode, export_config, policy, request, timeout,
};

const SECOND: &str = "bombay/identity/composed/second";

#[derive(Clone, Copy)]
enum Difference {
    Actor,
    Controller,
    Tenant,
    Protocol,
    Permission,
}

#[derive(Clone, Copy)]
enum Pair {
    DuplicateDurable,
    DurableThenActor(Option<Difference>),
    ActorThenDurable,
}

impl Pair {
    fn configure(self, second: &mut IdentityExportConfig) -> SubmissionPermission {
        SECOND.clone_into(&mut second.key);
        match self {
            Pair::DurableThenActor(Some(Difference::Actor)) => {
                second.actor.name =
                    ActorName::try_from(Box::from("other-actor")).expect("actor name");
                SubmissionPermission::Send
            }
            Pair::DurableThenActor(Some(Difference::Controller)) => {
                second.actor.controller = alternate_controller();
                SubmissionPermission::Send
            }
            Pair::DurableThenActor(Some(Difference::Tenant)) => {
                second.tenant = TenantId::try_from(Box::from("other-tenant")).expect("tenant");
                SubmissionPermission::Send
            }
            Pair::DurableThenActor(Some(Difference::Protocol)) => {
                second.protocol =
                    ProtocolName::try_from(Box::from("other-protocol")).expect("protocol");
                SubmissionPermission::Send
            }
            Pair::DurableThenActor(Some(Difference::Permission)) => {
                SubmissionPermission::Administer
            }
            _ => SubmissionPermission::Send,
        }
    }

    fn assert_startup<Work>(
        self,
        run: &NodeRun<Work, ()>,
        invocations: u32,
        receipts: &[Option<Result<(), ExportError>>; 2],
    ) {
        assert!(run.shutdown.is_ok());
        if matches!(self, Pair::DurableThenActor(None) | Pair::ActorThenDurable) {
            assert!(
                matches!(run.work, NodeWork::NotInvoked(_)),
                "Node startup must reject the duplicate signed selector before Work"
            );
            assert_eq!(invocations, 0);
            assert!(
                matches!(receipts, [None, Some(Err(ExportError::DuplicateTarget))]),
                "{receipts:?}"
            );
        } else {
            assert!(
                matches!(receipts, [Some(Ok(())), Some(Ok(()))]),
                "{receipts:?}"
            );
            assert!(matches!(run.work, NodeWork::Completed(())));
            assert_eq!(invocations, 1);
        }
    }

    fn assert_traffic(decodes: usize, left: &Seed, right: &Seed) {
        assert_eq!(decodes, 0);
        left.assert_no_dispatch();
        right.assert_no_dispatch();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_durable_selectors_refuse_node_startup() {
    check(Pair::DuplicateDurable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_duplicate_selectors_refuse_node_startup_in_both_orders() {
    check(Pair::DurableThenActor(None)).await;
    check(Pair::ActorThenDurable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disjoint_signed_selectors_can_share_the_root() {
    for difference in [
        Difference::Actor,
        Difference::Controller,
        Difference::Tenant,
        Difference::Protocol,
        Difference::Permission,
    ] {
        check(Pair::DurableThenActor(Some(difference))).await;
    }
}

async fn check(pair: Pair) {
    let left = Seed::new().await;
    let right = Seed::new().await;
    let app = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .entities(DurableEntity::new(left.port.clone()));
    let composed: Pin<Box<dyn Future<Output = ()>>> = if matches!(pair, Pair::DuplicateDurable) {
        // A second family of one definition type is what the application refuses at startup.
        let duplicate = app.entities(DurableEntity::new(right.port.clone()));
        Box::pin(compose(pair, duplicate, left, right))
    } else {
        Box::pin(compose(pair, app, left, right))
    };
    timeout(DEADLINE, composed)
        .await
        .expect("the composed Node joins");
}

#[expect(
    clippy::too_many_lines,
    reason = "keep both export bindings and their joined startup in one fixture"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn compose<Families: FamilyDeclarations>(
    pair: Pair,
    app: App<(StopOnShutdown<Counter>, ()), Families>,
    left: Seed,
    right: Seed,
) {
    let action = Action::Read;
    let [first_target, second_target] = [&left, &right].map(|seed| {
        seed.port
            .describe_target(ENTITY.to_owned())
            .expect("configured durable target")
    });
    let first = export_config(&first_target, NonZeroUsize::MIN);
    let mut second = export_config(&second_target, NonZeroUsize::MIN);
    let permission = pair.configure(&mut second);
    let template = request(
        &RuntimeSessionId::try_from(Box::<str>::from("composition")).expect("template runtime"),
        whitebox::FIRST_ACTOR,
    );
    let node = app
        .open_identity_node(
            configuration("tls/localhost:0", &EndpointRole::Receiver),
            IdentityDeployment {
                mode: DeploymentMode::ExplicitTest,
                deployment: template.deployment.clone(),
                host: template.target.node,
                replay_sessions: NonZeroUsize::MIN,
            },
        )
        .await
        .expect("native identity Node opens");
    let runtime =
        RuntimeSessionId::try_from(node.runtime_id().into_boxed_str()).expect("actual runtime");
    let actions = [Action::Read, action];
    let templates = [(&first, actions[0]), (&second, actions[1])].map(|(config, action)| {
        let mut binding = request(&runtime, whitebox::FIRST_ACTOR);
        binding.scope.actor = config.actor.clone();
        binding.scope.tenant = config.tenant.clone();
        binding.scope.protocol = config.protocol.clone();
        binding.scope.operation = action.operation();
        binding
    });
    let scopes = [0, 1].map(|index| BTreeSet::from([templates[index].scope.clone()]));
    let authorities =
        [0, 1].map(|index| Mutex::new(policy(&templates[index], scopes[index].clone())));
    let records = [0, 1].map(|index| {
        [Record::new(
            &Envelope {
                sequence: index as u64 + 1,
                claimed: actions[index],
                selected: actions[index],
                marker: 0,
            },
            &templates[index],
            &scopes[index],
            GrantRoute::Primary,
        )]
    });
    let signed = RefCell::new(Vec::new());
    let decoded = Cell::new(0);
    let revoke_after_loan = Cell::new(None);
    let identity = |index: usize| {
        Identity::new(
            DeploymentMode::ExplicitTest,
            templates[index].deployment.clone(),
            Provider {
                records: &records[index],
                signed: &signed,
                rotate_during: None,
                disposals: None,
                authority: &authorities[index],
            },
            Policy {
                authority: &authorities[index],
                revoke_after_loan: &revoke_after_loan,
            },
        )
        .expect("recorded identity for this deployment")
    };
    let codec = |index: usize| Codec {
        template: &templates[index],
        decoded: &decoded,
    };
    let declare = |action| {
        durable_reply(
            move |_: Envelope| {
                Ok(move || match action {
                    Action::Read => DurableRequest::Recover(command(b"original")),
                    Action::Increment => DurableRequest::execute(command(CHANGE)),
                })
            },
            encode,
        )
        .with_operation(action.operation().name)
    };
    let durable = DurableExport::with_durable_target(
        first,
        first_target,
        declare(actions[0]),
        codec(0),
        identity(0),
    )
    .expect("first durable route");
    let invoked = Cell::new(0);
    let ran = &invoked;
    let work = async move |running: &RunningApp<_, _>| {
        ran.set(1);
        whitebox::handle::<StopOnShutdown<Counter>, _, _, _>(running)
            .shutdown()
            .expect("Node Work stops the root");
    };

    let (outcome, receipts) = match pair {
        Pair::DuplicateDurable => {
            let sibling = DurableExport::with_durable_target(
                second,
                second_target,
                declare(action),
                codec(1),
                identity(1),
            )
            .expect("second durable route");
            let mut node = node
                .exports::<StopOnShutdown<Counter>, _, _, _, _>((durable, sibling), async |_| {
                    Ok::<_, Never>(((), ()))
                });
            let refused = node.run_with(work).await;
            assert!(matches!(
                refused,
                Err(NodeExecutionRefusal::Startup {
                    cause: StartupError::DuplicateFamily { .. },
                    ..
                })
            ));
            assert_eq!(invoked.get(), 0);
            node.close().await.expect("native session closes");
            let (first, second) = whitebox::into_exports(node);
            assert!(startup(first.into_export()).is_none());
            assert!(startup(second.into_export()).is_none());
            Pair::assert_traffic(decoded.get(), &left, &right);
            return;
        }
        Pair::DurableThenActor(_) | Pair::ActorThenDurable => {
            let projection = |marker| {
                submission::<_, Counter, _, _>(
                    move |input: Envelope| {
                        if input.marker == marker {
                            Ok(|| CounterMessage::Increment)
                        } else {
                            Err(input)
                        }
                    },
                    |_: &VerifiedEvidence,
                     _: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                        Ok::<_, Infallible>(SUBMITTED.into())
                    },
                )
                .with_operation(action.operation().name, permission)
            };
            let actor = Export::with_identity(
                second,
                (projection(0), projection(1)),
                codec(1),
                identity(1),
            );
            if matches!(pair, Pair::ActorThenDurable) {
                let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(
                    (actor, durable),
                    async |live| Ok::<_, Never>((live.root().established_recipient(), ())),
                );
                let outcome = node.run_with(work).await.expect("joined Node run");
                let parts = node.into_parts().expect("joined Node");
                parts.close.expect("native session closes");
                (
                    outcome,
                    [
                        startup(parts.exports.0),
                        startup(parts.exports.1.into_export()),
                    ],
                )
            } else {
                let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(
                    (durable, actor),
                    async |live| Ok::<_, Never>(((), live.root().established_recipient())),
                );
                let outcome = node.run_with(work).await.expect("joined Node run");
                let parts = node.into_parts().expect("joined Node");
                parts.close.expect("native session closes");
                (
                    outcome,
                    [
                        startup(parts.exports.0.into_export()),
                        startup(parts.exports.1),
                    ],
                )
            }
        }
    };
    pair.assert_startup(&outcome, invoked.get(), &receipts);
    Pair::assert_traffic(decoded.get(), &left, &right);
}

fn startup<Inputs, Declarations, Entry>(
    export: Export<Inputs, Declarations, Entry>,
) -> Option<Result<(), ExportError>> {
    let (_, _, startup, withdrawal, diagnostics, _) = export.into_parts();
    assert!(diagnostics.is_empty());
    if matches!(startup, Some(Ok(()))) {
        assert!(matches!(withdrawal, Some(Ok(()))));
    } else {
        assert!(withdrawal.is_none());
    }
    startup
}
