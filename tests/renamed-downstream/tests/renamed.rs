//! Downstream expansion evidence for Bombay's renamed public dependency.

use core::any::type_name;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use actor_runtime::actors::ActorExt;
use actor_runtime::behavior::{
    Actions, BehaviorActed, CreateChild, CreationSequence, Creations, EstablishedDelivery,
    EstablishedRecipient, Never, NoBirths, NoSends, Step, Stopped, User, delegate_transition,
    initialize,
};
use actor_runtime::blocking::{self, BlockingLimiter};
use actor_runtime::ports::identity::{
    ActorHost, ActorName, AuthorityTime, CallerSession, DelegationChain, DelegationDepth,
    DelegationGrant, DelegationLimits, DelegationRoot, DeploymentId, GrantAuthority, GrantParent,
    GrantRefusal, IssuerAuthority, Operation, OperationName, OperationPermission, ProtocolName,
    RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId,
};
use actor_runtime::prelude::{Protocol, StopOnShutdown};
use actor_runtime::{
    ActorFailureAssessment, ActorNodeKind, ActorNodeStatus, ActorNotificationReceipts, ActorRef,
    Answer, App, ApplicationIdentity, ApplicationStopState, ApplicationStore, LaunchError,
    LaunchPhase, LocalCallError, OpenApp, ReplyHandle, RetirementAssessment, Snapshot,
    SnapshotWriter, StartupError, SupervisionStrategy, SupervisorGroup,
};

// These caller-owned names must not capture paths emitted by the macros.
mod bombay {
    pub struct ActorSpace;
}

const STEP_LIMIT: Duration = Duration::from_secs(5);

/// How long one call to a restarting member may take before it is retried.
const ATTEMPT: Duration = Duration::from_millis(250);

async fn within<Step: Future>(step: Step) -> Step::Output {
    actor_runtime::time::timeout(STEP_LIMIT, step)
        .await
        .expect("the awaited step finishes within its limit")
}

/// What the runtime did with each observed actor.
#[derive(Default)]
struct Observed {
    initialized: AtomicUsize,
    /// The value each actor held when it was destroyed.
    destroyed: Mutex<Vec<u64>>,
}

impl Observed {
    fn destroyed(&self) -> Vec<u64> {
        self.destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn destroy(&self, value: u64) {
        self.destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(value);
    }
}

struct NamedActor<T> {
    value: u64,
    observed: Arc<Observed>,
    marker: PhantomData<T>,
}

impl<T> Drop for NamedActor<T> {
    fn drop(&mut self) {
        self.observed.destroy(self.value);
    }
}

#[actor_runtime::actor]
impl<T> NamedActor<T>
where
    T: Send + Sync + 'static,
{
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the actor initialization contract returns its typed success/error carrier"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        self.observed.initialized.fetch_add(1, Ordering::SeqCst);
        Ok(Actions::cont())
    }

    fn receive(&mut self, amount: u8) -> BehaviorActed<Self> {
        self.value += u64::from(amount);
        Ok(Actions::cont())
    }
}

struct Emitter {
    observed: Arc<Observed>,
}

#[actor_runtime::actor(
    message = Never,
    births = { worker: StopOnShutdown<NamedActor<u8>> },
    creation_settlements = retain_for_retirement,
)]
impl Emitter {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the actor initialization contract returns its typed success/error carrier"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        let mut sequence = CreationSequence::new();
        let creation = sequence
            .issue()
            .expect("the first child correlation exists");
        Ok(Actions::new(
            NoSends,
            Creations::one(CreateChild::birth(
                creation,
                NamedActor::<u8> {
                    value: 19,
                    observed: Arc::clone(&self.observed),
                    marker: PhantomData,
                }
                .stop_on_shutdown(),
            )),
            Step::Stop(Stopped),
        ))
    }
}

struct TallyReplies;

impl Protocol for TallyReplies {
    type Addr = actor_runtime::MailAddr;
    type Msg = u64;
}

struct NoReplies;

impl Protocol for NoReplies {
    type Addr = actor_runtime::MailAddr;
    type Msg = Never;
}

enum TallyCommand {
    Record(u8),
    Read(EstablishedRecipient<TallyReplies>),
}

struct Tally {
    value: u64,
    observed: Arc<Observed>,
}

impl Drop for Tally {
    fn drop(&mut self) {
        self.observed.destroy(self.value);
    }
}

#[actor_runtime::actor(sends = { receipts: Vec<EstablishedDelivery<TallyReplies>> })]
impl Tally {
    fn receive(&mut self, command: TallyCommand) -> BehaviorActed<Self> {
        match command {
            TallyCommand::Record(amount) => {
                self.value += u64::from(amount);
                Ok(Actions::cont())
            }
            TallyCommand::Read(reply_to) => {
                Ok(Actions::stop().send_receipts(EstablishedDelivery::new(reply_to, self.value)))
            }
        }
    }
}

struct Ledger {
    total: u64,
}

#[actor_runtime::actor]
impl Ledger {
    fn record(&mut self, amount: u8) -> u64 {
        self.total += u64::from(amount);
        self.total
    }

    fn total(&self) -> u64 {
        self.total
    }
}

trait Rates: Clone + Send + Sync + 'static {
    fn rate(&self) -> u64;
}

#[derive(Clone)]
struct Flat(u64);

impl Rates for Flat {
    fn rate(&self) -> u64 {
        self.0
    }
}

/// Its parameter carries a name the generated items once used.
#[derive(Clone)]
struct Exchange<Client> {
    rates: Client,
}

#[actor_runtime::actor]
impl<Client: Rates> Exchange<Client> {
    async fn convert(&self, amount: u64) -> u64 {
        actor_runtime::yield_now().await;
        amount * self.rates.rate()
    }
}

#[test]
fn renamed_macros_keep_their_owner_paths_and_typed_products() {
    let observed = Arc::new(Observed::default());
    let mut actor = NamedActor::<u8> {
        value: 2,
        observed: Arc::clone(&observed),
        marker: PhantomData,
    };
    let initialization = initialize(&mut actor).expect("initialization succeeds");
    let expected: Actions<actor_runtime::MailAddr, Never, NoSends, NoBirths> = Actions::cont();
    assert_eq!(initialization, expected);
    assert_eq!(observed.initialized.load(Ordering::SeqCst), 1);

    let transition = delegate_transition(&mut actor, User::new(actor_runtime::MailAddr(3), 4))
        .expect("transition succeeds");
    assert_eq!(transition, expected);
    assert_eq!(actor.value, 6);

    let _: Option<bombay::ActorSpace> = None;

    let mut ledger = Ledger { total: 5 };
    assert_eq!(ledger.record(8), 13);
    assert_eq!(ledger.total(), 13);
}

#[actor_runtime::test]
async fn renamed_births_preserve_native_child_custody() {
    let observed = Arc::new(Observed::default());
    let app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let mut app = within(app.ready())
        .await
        .expect("the renamed application starts");

    let launched = within(
        app.launch(
            Emitter {
                observed: Arc::clone(&observed),
            }
            .stop_on_shutdown(),
        ),
    )
    .await;

    let Err(LaunchError::Actor { phase, retirement }) = launched else {
        panic!("an emitter that stops at initialization never publishes readiness");
    };
    assert_eq!(phase, LaunchPhase::Unpublished);
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(
        retirement.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    // The child was born, then retired by its actual parent with its state.
    assert_eq!(observed.initialized.load(Ordering::SeqCst), 1);
    assert_eq!(observed.destroyed(), [19]);
    let report = within(app.shutdown_with_report())
        .await
        .expect("the renamed application joins");
    assert_eq!(report.actors().len(), 0);
}

#[actor_runtime::test]
async fn renamed_external_actors_keep_inferred_replies_and_truthful_origins() {
    let observed = Arc::new(Observed::default());
    let mut app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let stop_on_shutdown = within(
        app.actor(
            Tally {
                value: 5,
                observed: Arc::clone(&observed),
            }
            .stop_on_shutdown(),
        ),
    )
    .await
    .expect("the renamed application starts");
    let app = within(app.ready())
        .await
        .expect("the renamed application starts");
    let tally = stop_on_shutdown
        .recipient()
        .expect("a single actor has an exact recipient");
    let sender = app
        .external::<NoReplies>()
        .expect("the sender identity is established");
    let mut client = app
        .external::<TallyReplies>()
        .expect("the reply endpoint is established");
    assert_ne!(client.address(), sender.address());

    sender
        .send(&tally, TallyCommand::Record(8))
        .await
        .unwrap_or_else(|_| panic!("the tally admits its actual command"));
    client
        .send(&tally, TallyCommand::Read(client.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the tally admits its inferred reply capability"));
    let reply = within(client.receive())
        .await
        .expect("the tally replies before stopping");
    assert_eq!(reply.message, 13);
    // The tally stopped itself, which ends the application's serving wait.
    within(app.stopped()).await;

    let report = within(app.shutdown_with_report())
        .await
        .expect("the renamed application joins");
    let [retired] = report.actors() else {
        panic!("the application retires exactly its registered tally");
    };
    assert_eq!(
        retired.actor(),
        core::any::type_name::<StopOnShutdown<Tally>>()
    );
    assert_eq!(reply.from, retired.address());
    assert_eq!(
        retired.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        retired.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(matches!(
        retired.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    assert_eq!(observed.destroyed(), [13]);
}

#[actor_runtime::test]
async fn renamed_method_actor_answers_through_its_generated_client() {
    let mut app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let ledger = within(app.actor(Ledger { total: 5 }))
        .await
        .expect("the renamed application starts");
    let app = within(app.ready())
        .await
        .expect("the renamed application starts");

    let recorded = within(ledger.record(8))
        .await
        .expect("the ledger answers its recorded total");
    assert_eq!(recorded, 13);
    let total = within(ledger.total())
        .await
        .expect("the ledger answers its total");
    assert_eq!(total, 13);

    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");
}

#[actor_runtime::test]
async fn renamed_generic_actor_answers_an_async_method_through_its_generated_client() {
    let mut app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let exchange = within(app.actor(Exchange { rates: Flat(3) }))
        .await
        .expect("the renamed application starts");
    let app = within(app.ready())
        .await
        .expect("the renamed application starts");

    let converted = within(exchange.convert(5))
        .await
        .expect("the exchange answers after its await");
    assert_eq!(converted, 15);

    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");
}

/// Converts an amount through the exchange and records it in the ledger, both
/// handed to it when the application starts.
#[derive(Clone)]
struct Teller {
    ledger: ActorRef<Ledger>,
    exchange: ActorRef<Exchange<Flat>>,
}

#[actor_runtime::actor]
impl Teller {
    async fn deposit(&self, amount: u8) -> Option<u64> {
        let converted = self.exchange.convert(u64::from(amount)).await.ok()?;
        let recorded = u8::try_from(converted).ok()?;
        self.ledger.record(recorded).await.ok()
    }
}

/// Registers a teller over actors that already run, on whichever application it is given,
/// as a function another crate exports would.
async fn open_teller<Store, Identity>(
    app: &mut OpenApp<Store, Identity>,
    teller: Teller,
) -> Result<ActorRef<Teller>, StartupError>
where
    Store: ApplicationStore,
    Identity: ApplicationIdentity,
{
    app.actor(teller).await
}

/// A group of registrations a library exports for any application that
/// already holds a `Ledger`: an exchange at its rate, then a teller over both.
struct Banking {
    rate: u64,
}

/// What [`Banking`] registered.
struct OpenBanking {
    exchange: ActorRef<Exchange<Flat>>,
    teller: ActorRef<Teller>,
}

impl Banking {
    async fn open<Store, Identity>(
        self,
        app: &mut OpenApp<Store, Identity>,
        ledger: ActorRef<Ledger>,
    ) -> Result<OpenBanking, StartupError>
    where
        Store: ApplicationStore,
        Identity: ApplicationIdentity,
    {
        let rates = Flat(self.rate);
        let exchange = app.actor(Exchange { rates }).await?;
        let teller = Teller {
            ledger,
            exchange: exchange.clone(),
        };
        let teller = open_teller(app, teller).await?;
        Ok(OpenBanking { exchange, teller })
    }
}

#[actor_runtime::test]
async fn renamed_generic_function_registers_an_actor_over_dependencies_started_in_any_order() {
    let mut app = within(App::begin().open())
        .await
        .expect("the application with the ledger registered first opens");
    let ledger = within(app.actor(Ledger { total: 1 }))
        .await
        .expect("the ledger starts");
    let exchange = within(app.actor(Exchange { rates: Flat(3) }))
        .await
        .expect("the exchange starts");
    let teller = Teller {
        ledger: ledger.clone(),
        exchange,
    };
    let teller = within(open_teller(&mut app, teller))
        .await
        .expect("the teller starts");
    let app = within(app.ready())
        .await
        .expect("the application with the ledger registered first starts");
    let deposited = within(teller.deposit(4)).await.expect("the teller answers");
    assert_eq!(deposited, Some(13));
    let total = within(ledger.total())
        .await
        .expect("the ledger answers its total");
    assert_eq!(total, 13);
    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");

    let mut app = within(App::begin().open())
        .await
        .expect("the application with the exchange registered first opens");
    let exchange = within(app.actor(Exchange { rates: Flat(2) }))
        .await
        .expect("the exchange starts");
    let ledger = within(app.actor(Ledger { total: 10 }))
        .await
        .expect("the ledger starts");
    let teller = within(open_teller(&mut app, Teller { ledger, exchange }))
        .await
        .expect("the teller starts");
    let app = within(app.ready())
        .await
        .expect("the application with the exchange registered first starts");
    let deposited = within(teller.deposit(6)).await.expect("the teller answers");
    assert_eq!(deposited, Some(22));
    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");
}

#[actor_runtime::test]
async fn renamed_generic_subsystem_opens_on_any_application_holding_its_dependency() {
    let mut app = within(App::begin().open())
        .await
        .expect("the application with the ledger registered last opens");
    let ledger = within(app.actor(Ledger { total: 2 }))
        .await
        .expect("the ledger starts");
    let OpenBanking { exchange, teller } = within(Banking { rate: 5 }.open(&mut app, ledger))
        .await
        .expect("the subsystem starts");
    let app = within(app.ready())
        .await
        .expect("the application with the ledger registered last starts");
    let deposited = within(teller.deposit(3))
        .await
        .expect("the installed teller answers");
    assert_eq!(deposited, Some(17));
    let converted = within(exchange.convert(7))
        .await
        .expect("the installed exchange answers");
    assert_eq!(converted, 35);
    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");

    let Snapshot { writer, reader } = Snapshot::new(0);
    let mut app = within(App::begin().open())
        .await
        .expect("the application with the ledger registered deeper opens");
    let ledger = within(app.actor(Ledger { total: 40 }))
        .await
        .expect("the ledger starts");
    let quotes = within(app.actor(Quotes { published: writer }))
        .await
        .expect("the quotes start");
    let banking = within(Banking { rate: 4 }.open(&mut app, ledger))
        .await
        .expect("the subsystem starts");
    let app = within(app.ready())
        .await
        .expect("the application with the ledger registered deeper starts");
    let deposited = within(banking.teller.deposit(9))
        .await
        .expect("the installed teller answers");
    assert_eq!(deposited, Some(76));
    let quoted = within(quotes.quote(8))
        .await
        .expect("the earlier registration still answers");
    assert_eq!(quoted, 8);
    assert_eq!(*reader.load(), 8);
    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");
}

/// Publishes each accepted price before it answers.
struct Quotes {
    published: SnapshotWriter<u64>,
}

#[actor_runtime::actor]
impl Quotes {
    fn quote(&mut self, price: u64, reply: ReplyHandle<u64>) -> Vec<Answer> {
        vec![self.published.stage(price), reply.stage(price)]
    }
}

#[actor_runtime::main(worker_threads = 2)]
async fn serve_one_quote(price: u64) -> Result<u64, blocking::BlockingError> {
    let Snapshot { writer, reader } = Snapshot::new(0);
    let mut app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let quotes = within(app.actor(Quotes { published: writer }))
        .await
        .expect("the renamed application starts");
    let app = within(app.ready())
        .await
        .expect("the renamed application starts");
    let answered = within(quotes.quote(price))
        .await
        .expect("the quotes answer");
    assert_eq!(answered, price);
    assert_eq!(*reader.load(), price);
    within(app.shutdown())
        .await
        .expect("the renamed application retires clean");

    let published = reader.load();
    let doubled = blocking::run(move || *published * 2).await?;
    BlockingLimiter::new(NonZeroUsize::MIN)
        .run(move || doubled + 1)
        .await
}

#[test]
fn renamed_application_hosts_itself_without_an_async_runtime_dependency() {
    assert_eq!(serve_one_quote(4).expect("the blocking work returns"), 9);
}

#[test]
fn downstream_crate_calls_delegation_chain_authorize_with_exported_grant_authority() {
    let caller = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("valid caller AID");
    let controller = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("valid controller AID");
    let host = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("valid host AID");
    let grant_id = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("valid grant ID");
    let deployment = DeploymentId::try_from(Box::from("test-deployment")).expect("deployment");
    let scope = RequestScope {
        tenant: TenantId::try_from(Box::from("test-tenant")).expect("tenant"),
        actor: ScopedActorId {
            controller,
            name: ActorName::try_from(Box::from("counter")).expect("actor"),
        },
        protocol: ProtocolName::try_from(Box::from("counter-v1")).expect("protocol"),
        operation: Operation {
            name: OperationName::try_from(Box::from("read")).expect("operation"),
            permission: OperationPermission::Send,
        },
    };
    let request = RequestBinding {
        caller: CallerSession {
            principal: caller,
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).expect("runtime"),
        },
        deployment: deployment.clone(),
        scope: scope.clone(),
        target: ActorHost {
            node: host,
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("host runtime"),
            generation: 1,
        },
        sequence: 1,
        grant_issuer: scope.actor.controller.clone(),
        authority_revision: 1,
        forwarding: None,
    };
    let grant = DelegationGrant {
        id: grant_id,
        deployment: deployment.clone(),
        parent: GrantParent::Root,
        issuer: request.grant_issuer.clone(),
        subject: request.caller.principal.clone(),
        issuer_revision: 1,
        expires_at: AuthorityTime(100),
        scopes: BTreeSet::from([scope.clone()]),
    };
    let chain = DelegationChain::new(
        vec![grant],
        DelegationLimits {
            depth: NonZeroUsize::MIN,
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
    .expect("valid single-link delegation");
    let root = DelegationRoot {
        deployment,
        issuer: request.grant_issuer.clone(),
        expires_at: AuthorityTime(100),
        depth: DelegationDepth::UpTo(NonZeroUsize::MIN),
        scopes: BTreeSet::from([scope]),
    };
    let issuers = BTreeMap::from([(
        request.grant_issuer.clone(),
        IssuerAuthority::Active { revision: 1 },
    )]);

    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &root,
                issuers: &issuers,
                now: AuthorityTime(50),
            },
        ),
        Ok(())
    );
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &root,
                issuers: &issuers,
                now: AuthorityTime(100),
            },
        ),
        Err(GrantRefusal::Expired)
    );
}

/// Keeps a count; the member its group declares first.
#[derive(Clone)]
struct Stock {
    held: u64,
}

#[actor_runtime::actor]
impl Stock {
    fn add(&mut self, amount: u64) -> u64 {
        self.held += amount;
        self.held
    }

    fn held(&self) -> u64 {
        self.held
    }
}

/// Reads the sibling declared before it and fails on request.
#[derive(Clone)]
struct Picker {
    stock: ActorRef<Stock>,
}

#[actor_runtime::actor]
impl Picker {
    /// The sibling's answer, or `None` while it has no ready worker.
    async fn stocked(&self) -> Option<u64> {
        self.stock.held().await.ok()
    }

    fn fail(&mut self) -> u64 {
        panic!("the picker fails on request");
    }
}

#[actor_runtime::test]
async fn renamed_supervisor_group_restarts_its_later_member_and_is_inspected() {
    let mut app = within(App::begin().open())
        .await
        .expect("the renamed application starts");
    let group = within(
        app.supervisor(
            SupervisorGroup::rest_for_one()
                .actor(Stock { held: 5 })
                .actor_with(|group| Picker {
                    stock: group.actor::<Stock, _>(),
                }),
        ),
    )
    .await
    .expect("the renamed application starts");
    let app = within(app.ready())
        .await
        .expect("the renamed application starts");
    let stock = group.actor::<Stock, _>();
    let picker = group.actor::<Picker, _>();
    let added = within(stock.add(3)).await.expect("the stock answers");
    assert_eq!(added, 8);
    let stocked = within(picker.stocked())
        .await
        .expect("the picker answers through its sibling");
    assert_eq!(stocked, Some(8));

    let failed = within(picker.fail()).await;
    assert!(matches!(failed, Err(LocalCallError::Unanswered)));

    // The same reference reaches the replacement, whose own reference reaches
    // the earlier sibling that was never replaced and kept its state.
    let stocked = within(async {
        loop {
            let attempt = actor_runtime::time::timeout(ATTEMPT, picker.stocked()).await;
            if let Ok(Ok(Some(held))) = attempt {
                break held;
            }
            actor_runtime::yield_now().await;
        }
    })
    .await;
    assert_eq!(stocked, 8);

    let tree = within(async {
        loop {
            let tree = app.supervision_tree();
            if tree.nodes.iter().any(|node| node.restarts == 1) {
                break tree;
            }
            actor_runtime::yield_now().await;
        }
    })
    .await;
    assert_eq!(tree.stop_state, ApplicationStopState::Active);
    let [group] = tree.nodes.as_slice() else {
        panic!("a group is one node: {tree:?}");
    };
    assert!(matches!(
        group.kind,
        ActorNodeKind::SupervisorGroup {
            strategy: SupervisionStrategy::RestForOne,
            ..
        }
    ));
    assert_eq!(group.status, ActorNodeStatus::Running);
    assert_eq!(group.restarts, 1);
    assert_eq!(group.failures, 1);
    let [stock_member, picker_member] = group.members.as_slice() else {
        panic!("the group reports both members: {group:?}");
    };
    assert_eq!(stock_member.role_index, 0);
    assert_eq!(stock_member.name, type_name::<Stock>());
    assert_eq!(stock_member.restarts, 0);
    assert_eq!(stock_member.failures, 0);
    assert_eq!(picker_member.role_index, 1);
    assert_eq!(picker_member.name, type_name::<Picker>());
    assert_eq!(picker_member.restarts, 1);
    assert_eq!(picker_member.failures, 1);

    let report = within(app.shutdown_with_report())
        .await
        .expect("the renamed application joins every actor");
    let assessment = report.assessment();
    assert_eq!(assessment.retirement(), RetirementAssessment::Established);
    assert_eq!(assessment.failures(), ActorFailureAssessment::FailuresFound);
}
