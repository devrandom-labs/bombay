use super::super::protocol::{
    self, CounterOperation, EndpointRole, ProtectedMessage, Purpose, ReadReplyRef, ReadRequest,
    configuration, limits, recorded,
};
use super::super::{Counter, CounterMessage, MailLedger};
use crate::ApplicationHandle;
use crate::actors::ActorExt;
use crate::application::execution::ApplicationWorkPresence;
use crate::behavior::{Behavior, BehaviorBase, EstablishedRecipient, MessageProtocol, Never, User};
use crate::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityActivationError,
    EntityCapacity, EntityDefinition, EntityId, EntityRetirement,
};
use crate::remote::{CallbackExportInputs, Export, ExportLimits, RefusalRetention, reply};
use crate::{
    ActorRetirementReport, Application, ApplicationParts, ApplicationScope,
    ApplicationStagingError, EntityStagingRejection, MailAddr, WorkOutcome,
};
use behavior_actors::StopOnShutdown;
use core::future::{Future, Ready, poll_fn};
use core::pin::pin;
use core::task::Poll;
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};
use std::ptr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;

struct LedgerRole;

impl Drop for LedgerRole {
    fn drop(&mut self) {
        panic!("original ledger role disposal failure");
    }
}

struct InvocationDisposal {
    cause: Option<Arc<Vec<u8>>>,
}

impl Drop for InvocationDisposal {
    fn drop(&mut self) {
        if let Some(cause) = self.cause.take() {
            panic_any(cause);
        }
    }
}

crate::topology! {
    topology {
        root: Counter {}
        hosts { ledger: MailLedger; }
        members { Ledger(LedgerRole) => ledger; }
        ledger {}
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one original staging and independent invocation-disposal trace"
)]
fn invocation_disposal_keeps_original_staging_rejection() {
    let observations = {
        let host = Builder::new_current_thread().enable_all().build().unwrap();
        host.block_on(async {
            let calls = Rc::new(Cell::new(0));
            let invoked = Rc::clone(&calls);
            let work = Box::new(vec![139_u8, 149]);
            let original_work = ptr::from_ref(work.as_ref());
            let cause = Arc::new(vec![151_u8, 157]);
            let original_cause = Arc::as_ptr(&cause);
            let disposal = InvocationDisposal { cause: Some(cause) };
            let application = Application::with_topology(
                Counter::new().stop_on_shutdown(),
                topology::Topology::new(),
            )
            .child(
                LedgerRole,
                MailLedger {
                    entries: Vec::new(),
                },
            );
            let (execution, (receiving, received_families)) = application
                .execute_with_entities_invocation(
                    ApplicationWorkPresence::<_, Never>::Supplied((
                        work,
                        move |work: Box<Vec<u8>>,
                              application: ApplicationHandle<
                            <Counter as Behavior>::Protocol,
                            <StopOnShutdown<Counter> as Behavior>::Event,
                        >| {
                            let _original_disposal = &disposal;
                            invoked.set(invoked.get() + 1);
                            async move { (work, application.shutdown()) }
                        },
                    )),
                    None::<fn(&_) -> Ready<Result<Option<Ready<()>>, ()>>>,
                )
                .unwrap_or_else(|_| panic!("the actual host is entered"));
            let mut execution = Box::pin(execution);
            let fault = poll_fn(|context| {
                match catch_unwind(AssertUnwindSafe(|| execution.as_mut().poll(context))) {
                    Ok(Poll::Pending) => Poll::Pending,
                    actual => Poll::Ready(actual),
                }
            })
            .await;
            drop(execution);
            let (outcome, families) = {
                let mut receiving = pin!(receiving);
                let mut received_families = pin!(received_families);
                poll_fn(|context| {
                    Poll::Ready((
                        receiving.as_mut().poll(context),
                        received_families.as_mut().poll(context),
                    ))
                })
                .await
            };
            move || {
                let (Poll::Ready((work, root_report, root, notifications)), Poll::Ready(())) =
                    (outcome, families)
                else {
                    panic!("both original receivers must be ready after execution surrender");
                };
                let work = work.into_supplied_with_entities();
                assert!(root.is_err());
                assert!(notifications.is_err());
                assert!(root_report.is_none());
                let WorkOutcome::StagingRejected {
                    inputs:
                        EntityStagingRejection {
                            root: _counter,
                            spaces: _spaces,
                            families: (),
                            work,
                            failure,
                            scope: _scope,
                        },
                } = work
                else {
                    panic!("staging rejection must own original Work before Invoke disposal");
                };
                assert_eq!(ptr::from_ref(work.as_ref()), original_work);
                assert_eq!(work.as_slice(), [139, 149]);
                assert_eq!(calls.get(), 0);
                let Err(cause) = fault else {
                    panic!("the original invocation disposal must unwind");
                };
                let cause = cause
                    .downcast_ref::<Arc<Vec<u8>>>()
                    .expect("original typed invocation cause");
                assert_eq!(Arc::as_ptr(cause), original_cause);
                assert_eq!(cause.as_slice(), [151, 157]);
                let ApplicationStagingError::RoleDisposalPanicked {
                    actor,
                    children: _children,
                    cause,
                    ..
                } = failure
                else {
                    panic!("the independently caught original role disposal survives");
                };
                assert_eq!(actor.entries, []);
                assert_eq!(
                    cause.downcast_ref::<&'static str>(),
                    Some(&"original ledger role disposal failure")
                );
            }
        })
    };
    observations();
}

#[derive(Clone)]
struct ColdCountersRole(Arc<Vec<u8>>);

struct ColdCounters {
    original: Arc<Vec<u8>>,
}

impl EntityDefinition for ColdCounters {
    type Id = u64;
    type Behavior = StopOnShutdown<Counter>;
    type Hosts = entity_topology::Topology;
    type HydrationError = Never;
    type Terminal = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the hydration port stays cold when staging rejects before family installation"
    )]
    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Counter::new().stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<u64>,
        _: ActivationId,
        failure: EntityActivationError<Never, Self::Behavior, Never>,
    ) {
        drop(failure);
        panic!("staging rejection prevents any entity activation");
    }

    fn admission_refused(&self, _: EntityId<u64>, failure: AdmissionFailure<CounterMessage>) {
        drop(failure);
        panic!("staging rejection prevents any entity admission");
    }

    fn forced_retirement(&self, _: &EntityId<u64>, _: ActivationId, _: DrainFailure) {
        panic!("staging rejection prevents any entity retirement");
    }

    fn retired(
        &self,
        _: &EntityId<u64>,
        _: ActivationId,
        retirement: EntityRetirement<Self>,
        report: ActorRetirementReport,
    ) {
        drop((retirement, report));
        panic!("staging rejection prevents any entity retirement");
    }
}

crate::topology! {
    entity_topology {
        root: Counter {}
        hosts { counters: Counter; ledger: MailLedger; }
        members { Ledger(LedgerRole) => ledger; }
        families { counter: ColdCounters; }
        counter {}
        ledger {}
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one absent-work Node::run staging-rejection trace retains export, cold entity family, cold child and typed failure custody"
)]
async fn absent_node_run_retains_entity_staging_rejection() {
    timeout(Duration::from_secs(10), async {
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "staging-rejection",
            caller: "caller",
            controller: "owner",
            actor: "counter",
            host: "receiver",
            protocol: "counter",
            target_assignment: "counter",
            logical_session: 269,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            recorded::verify::<CounterOperation>(
                &ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.into(),
                },
                &registered,
                binding,
            )
            .await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            Err::<Box<[u8]>, _>(protocol::VerificationError::Invalid)
        };
        let current =
            |receipt: &recorded::Receipt<CounterOperation>, runtime: &str, target: MailAddr| {
                let scope = recorded::projection(receipt);
                if scope.kind == Purpose::Request
                    && scope.bombay.runtime_generation.as_ref() == runtime
                    && scope.bombay.actor_generation == target.0
                    && recorded::identity(receipt).0 == &binding
                {
                    Ok(())
                } else {
                    Err(protocol::VerificationError::Invalid)
                }
            };
        let maximum = NonZeroUsize::new(2).unwrap();
        let export = Export::new(
            CallbackExportInputs {
                key: "bombay/staging-rejection/absent-read".to_owned(),
                limits: ExportLimits {
                    refusals: RefusalRetention::Retain,
                    queued_queries: maximum,
                    retained_queries: maximum,
                    retained_requests: maximum,
                    diagnostics: maximum,
                },
                json_limits: limits(),
                decode: |bytes: &[u8]| {
                    serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                        .map(|request| request.operation)
                },
                verify: &verify,
                protect: &protect,
                same_request:
                    |left: &recorded::Receipt<CounterOperation>,
                     right: &recorded::Receipt<CounterOperation>| {
                        recorded::identity(left) == recorded::identity(right)
                    },
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(CounterMessage::Read),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef {
                        bombay: &scope.bombay,
                        kind: Purpose::ReadReply,
                        operation: &scope.operation,
                        value: &original.message,
                    })
                    .map(Vec::into_boxed_slice)
                },
            ),
        );

        let role_bytes = Arc::new(vec![163_u8, 167]);
        let original_role = Arc::downgrade(&role_bytes);
        let family_bytes = Arc::new(vec![173_u8, 179]);
        let original_family = Arc::downgrade(&family_bytes);
        let ledger_entry: Box<[u8]> = Box::from([181_u8, 191]);
        let original_ledger_entry = ledger_entry.as_ptr();
        let binder_calls = Cell::new(0);
        let binder_invoked = &binder_calls;

        let scope = ApplicationScope::new();
        let initial_endpoint = scope
            .external::<MessageProtocol<MailAddr, u64>>()
            .expect("pre-staging external endpoint allocates from scope");
        let initial_address = initial_endpoint.address();
        let capacity =
            EntityCapacity::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(1).unwrap())
                .expect("valid entity capacity");
        let application = scope
            .with_topology(
                Counter::new().stop_on_shutdown(),
                entity_topology::Topology::new(),
            )
            .child(
                LedgerRole,
                MailLedger {
                    entries: vec![(MailAddr(17), ledger_entry)],
                },
            )
            .entity_family(
                ColdCountersRole(role_bytes),
                ColdCounters {
                    original: family_bytes,
                },
                DirectoryConfig::default(),
                capacity,
            );
        let node = application
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver))
            .await
            .unwrap_or_else(|_| panic!("the cold Node opens before staging"));
        let mut node = node.exports(export, async move |application| {
            binder_invoked.set(binder_invoked.get() + 1);
            let target: EstablishedRecipient<Counter> = application.root().established_recipient();
            Ok::<_, Never>(target)
        });
        let outcome = node
            .run()
            .await
            .unwrap_or_else(|_| panic!("absent-work Node::run issues execution"));
        let ApplicationParts {
            disposition,
            root_report,
            root: joined_root,
            notifications,
            families: (family_shutdown, ()),
        } = outcome.into_parts();
        assert!(root_report.is_none());
        assert!(joined_root.is_err());
        assert!(notifications.is_err());
        assert!(family_shutdown.is_err());
        assert_eq!(binder_calls.get(), 0);

        let WorkOutcome::StagingRejected {
            inputs:
                EntityStagingRejection {
                    root,
                    spaces,
                    families,
                    work,
                    failure,
                    scope: returned_scope,
                },
        } = disposition
        else {
            panic!("absent-work Node::run must retain EntityStagingRejection");
        };
        assert!(work.is_none());
        let ApplicationStagingError::RoleDisposalPanicked {
            actor,
            children,
            cause,
            ..
        } = failure
        else {
            panic!("absent-work staging rejection retains the original role disposal failure");
        };
        let creates = children.into_creates();
        assert!(creates.is_empty());
        assert_eq!(actor.entries.len(), 1);
        assert_eq!(actor.entries[0].0, MailAddr(17));
        assert_eq!(actor.entries[0].1.as_ptr(), original_ledger_entry);
        assert_eq!(actor.entries[0].1.as_ref(), [181, 191]);
        assert_eq!(
            cause.downcast_ref::<&'static str>(),
            Some(&"original ledger role disposal failure")
        );
        let _ = root.base();
        let (
            ColdCountersRole(returned_role),
            ColdCounters {
                original: returned_family,
            },
            returned_directory,
            returned_capacity,
            (),
        ) = families;
        assert_eq!(returned_role.as_slice(), [163, 167]);
        assert_eq!(returned_family.as_slice(), [173, 179]);
        assert_eq!(original_role.strong_count(), 1);
        assert_eq!(original_family.strong_count(), 1);
        let next_endpoint = returned_scope
            .external::<MessageProtocol<MailAddr, u64>>()
            .expect("recovered scope retains its live address allocator");
        let next_address = next_endpoint.address();
        assert_ne!(next_address, initial_address);
        let rebuilt = returned_scope.with_topology(root, spaces).entity_family(
            ColdCountersRole(returned_role),
            ColdCounters {
                original: returned_family,
            },
            returned_directory,
            returned_capacity,
        );

        let Err(node) = node.into_parts() else {
            panic!("uninvoked export binder remains retained when staging rejects before startup");
        };
        assert!(matches!(node.closed, Some(Ok(()))));
        assert!(node.poll_panic.is_none());
        assert!(node.disposal_panic.is_none());
        assert!(node.withdrawal_poll_panic.is_none());
        assert!(node.withdrawal_disposal_panic.is_none());
        let (_inputs, _declarations, startup, withdrawal, diagnostics, requests) =
            node.exports.into_parts();
        assert!(startup.is_none() && withdrawal.is_none());
        assert!(diagnostics.is_empty() && requests.is_empty());

        drop((rebuilt, actor, cause));
        assert_eq!(original_role.strong_count(), 0);
        assert_eq!(original_family.strong_count(), 0);
    })
    .await
    .expect("absent-work Node::run staging rejection finishes within watchdog");
}
