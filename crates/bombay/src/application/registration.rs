//! What an application can register and how each registration starts.

use core::any::TypeId;
use core::future::{Future, ready};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
#[cfg(feature = "remote")]
use std::sync::Weak;

use behavior::{AllocationRejection, Here, Inside};
#[cfg(feature = "remote")]
use communication::ControlSender;
use tokio::runtime::TryCurrentError;

use super::actor::{LocalClient, RegisteredActor};
#[cfg(feature = "remote")]
use super::node::ExportRoot;
use super::root::{InterpretedHost, LaunchOn, Outermost, RootBehavior, ShutdownLane};
use super::{Custody, JoinAfter, Retired, RunningActor, actor_name};
use crate::capabilities::interpreters::{Interpreted, InterpreterFactory, Runtime};
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::StreamScope;
use crate::launch::{
    LaunchPhase, LaunchRefusal, ReportedTask, RootActor, SettleUnread, SpawnError, keep_unread,
};
use crate::observe;
use crate::terminal::ShutdownReport;
use crate::termination::{ActorFailureAssessment, ActorRetirementReport};
use crate::topology::AppSpaces;

/// A value [`App::actor`](crate::App::actor) registers on an application
/// whose store is `Store`.
///
/// Implemented for every [`RegisteredActor`], which runs as a single actor,
/// for the [`Pooled`](crate::Pooled) and [`Supervised`](crate::Supervised)
/// forms of a method actor, and, with the `durable` feature, for every
/// `#[mnesis::aggregate]` once the application has a store. `Kind` is always
/// inferred.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be registered on this `App`",
    label = "not an actor registration, or an aggregate on an `App` without a store",
    note = "an `#[mnesis::aggregate]` needs a store first: `App::new().store(store).actor(Aggregate)`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime starts registrations; applications choose among the provided registration kinds"
)]
pub trait Registration<Store, Kind> {
    /// What the application keeps until it starts.
    type Entry: StartEntry;

    /// Bind this registration to the application's store.
    fn entry(self, store: &Store) -> Self::Entry;
}

/// [`Registration`] kind of an actor, pool or supervised actor.
pub enum ActorRegistration {}

impl<R: StartRegistration, Store> Registration<Store, ActorRegistration> for R {
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self {
        self
    }
}

/// Every registration of one [`App`](crate::App), newest first: `()` when
/// empty, `(Registration, Registrations)` after each
/// [`App::actor`](crate::App::actor).
#[allow(
    private_bounds,
    reason = "only the runtime starts registrations; applications build the list through `App::actor`"
)]
pub trait Registrations: StartRegistrations {}

impl<R: StartRegistrations> Registrations for R {}

/// One registered actor's started client and, for a single actor, its export root.
pub(crate) struct Started<A: RegisteredActor> {
    pub(crate) client: A::Client,
    #[cfg(feature = "remote")]
    pub(crate) export: Option<ExportRoot<A>>,
}

pub(crate) trait StartRegistration: Send + 'static {
    /// The actor type this registration is looked up by.
    type Actor: RegisteredActor;

    /// Refuse a registration that cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self::Actor>, StartupRefusal>> + Send + '_;
}

/// The stream scope claimed by one hosted aggregate registration.
#[cfg(feature = "durable")]
pub(crate) struct RegisteredStreamScope {
    pub(crate) aggregate: &'static str,
    pub(crate) scope: StreamScope,
}

/// One element of the registration list: an actor registration or a hosted
/// aggregate.
pub(crate) trait StartEntry: Send + 'static {
    /// The type this entry is looked up and deduplicated by.
    type Key: 'static;
    /// What the started entry keeps for lookups.
    type Started: Send + Sync + 'static;

    /// Refuse an entry that cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal>;

    #[cfg(feature = "durable")]
    fn stream_scope(&self) -> Option<RegisteredStreamScope> {
        None
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + '_;
}

impl<R: StartRegistration> StartEntry for R {
    type Key = R::Actor;
    type Started = Started<R::Actor>;

    fn check(&self) -> Result<(), StartupRefusal> {
        StartRegistration::check(self)
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + '_ {
        StartRegistration::start(self, custody)
    }
}

pub(crate) trait StartRegistrations: Send + 'static {
    /// The started clients, in the same newest-first order.
    type Running: Send + Sync + 'static;

    /// Whether any of these registrations is looked up by `actor`.
    fn contains(actor: TypeId) -> bool;

    /// The first aggregate among these registrations that already holds `scope`.
    #[cfg(feature = "durable")]
    fn conflicting_stream_scope(&self, scope: &StreamScope) -> Option<&'static str>;

    /// Refuse the first registration, oldest first, that repeats an actor
    /// type or cannot start, before anything starts.
    fn check(&self) -> Result<(), StartupRefusal>;

    /// Start every registration oldest first.
    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Running, StartupRefusal>> + Send + '_;
}

impl StartRegistrations for () {
    type Running = ();

    fn contains(_actor: TypeId) -> bool {
        false
    }

    #[cfg(feature = "durable")]
    fn conflicting_stream_scope(&self, _scope: &StreamScope) -> Option<&'static str> {
        None
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn start(
        self,
        _custody: &mut Custody,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + '_ {
        ready(Ok(()))
    }
}

impl<R, Older> StartRegistrations for (R, Older)
where
    R: StartEntry,
    Older: StartRegistrations,
{
    type Running = (R::Started, Older::Running);

    fn contains(actor: TypeId) -> bool {
        actor == TypeId::of::<R::Key>() || Older::contains(actor)
    }

    #[cfg(feature = "durable")]
    fn conflicting_stream_scope(&self, scope: &StreamScope) -> Option<&'static str> {
        let (newest, older) = self;
        older.conflicting_stream_scope(scope).or_else(|| {
            newest
                .stream_scope()
                .filter(|claimed| &claimed.scope == scope)
                .map(|claimed| claimed.aggregate)
        })
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        let (newest, older) = self;
        older.check()?;
        if Older::contains(TypeId::of::<R::Key>()) {
            return Err(StartupRefusal::Duplicate {
                actor: actor_name::<R::Key>(),
            });
        }
        #[cfg(feature = "durable")]
        if let Some(claimed) = newest.stream_scope()
            && let Some(first) = older.conflicting_stream_scope(&claimed.scope)
        {
            return Err(StartupRefusal::SharedStreamSpace {
                first,
                second: claimed.aggregate,
            });
        }
        newest.check()
    }

    async fn start(self, custody: &mut Custody) -> Result<Self::Running, StartupRefusal> {
        let (newest, older) = self;
        let older = older.start(custody).await?;
        let newest = newest.start(custody).await?;
        Ok((newest, older))
    }
}

/// Registrations that include actor `A` at position `Index`: [`Here`](behavior::Here)
/// for the newest registration, [`Inside`](behavior::Inside) for an older one.
///
/// The compiler infers `Index`; write `app.actor::<A, _>()`.
#[diagnostic::on_unimplemented(
    message = "actor `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().actor(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started client out of the registration list"
)]
pub trait HasActor<A: RegisteredActor, Index>: SelectActor<A, Index> {}

impl<A, Index, Actors> HasActor<A, Index> for Actors
where
    A: RegisteredActor,
    Actors: SelectActor<A, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "actor `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().actor(...)` before `start`"
)]
pub(crate) trait SelectActor<A: RegisteredActor, Index>: StartRegistrations {
    fn started(running: &Self::Running) -> &Started<A>;
}

impl<R, Older> SelectActor<R::Actor, Here> for (R, Older)
where
    R: StartRegistration,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &Started<R::Actor> {
        &running.0
    }
}

impl<A, Index, R, Older> SelectActor<A, Inside<Index>> for (R, Older)
where
    A: RegisteredActor,
    R: StartEntry,
    Older: SelectActor<A, Index>,
{
    fn started(running: &Self::Running) -> &Started<A> {
        Older::started(&running.1)
    }
}

impl<A> StartRegistration for A
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    type Actor = Self;

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self>, StartupRefusal>> + Send + '_ {
        let host = Arc::clone(&custody.host().spaces);
        register(self, host, custody)
    }
}

/// Pair an interpreted behavior with the application's namespaces and its
/// own interpreter runtime.
fn hosted<Actor, Interpreter>(
    interpreted: Interpreted<Actor, Interpreter>,
    custody: &Custody,
) -> (Actor, Arc<InterpretedHost<Interpreter>>)
where
    Interpreter: InterpreterFactory,
{
    let host = (
        Arc::clone(&custody.host().spaces),
        Runtime::with_interpreter(interpreted.interpreter),
    );
    (interpreted.actor, Arc::new(host))
}

impl<A, Interpreter> StartRegistration for Interpreted<A, Interpreter>
where
    A: RegisteredActor,
    Interpreter: InterpreterFactory + 'static,
    A::Behavior: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Outermost>,
{
    type Actor = A;

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_ {
        let (actor, host) = hosted(self, custody);
        register(actor, host, custody)
    }
}

/// Start `registered` on `host` and keep its client and export root.
async fn register<A, Host>(
    registered: A,
    host: Arc<Host>,
    custody: &mut Custody,
) -> Result<Started<A>, StartupRefusal>
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<Host> + ShutdownLane<Outermost>,
    Host: Send + Sync + 'static,
{
    let actor = actor_name::<A>();
    let root = start_root_on::<_, _, Outermost>(
        actor,
        registered.into_behavior(),
        host,
        A::settle_unread,
        custody,
    )
    .await
    .map_err(|refusal| refusal.of(actor))?;
    let client = LocalClient::<A>::new(
        root.endpoint.established_recipient(),
        custody.host().allocations.clone(),
    );
    #[cfg(feature = "remote")]
    let export = Some(ExportRoot::<A> {
        endpoint: root.endpoint,
        shutdown_control: root.shutdown_control,
        retirement: root.running.retirement.clone(),
    });
    custody.track(root.running);
    Ok(Started {
        client: client.into(),
        #[cfg(feature = "remote")]
        export,
    })
}

/// A behavior [`RunningApp::launch`](crate::RunningApp::launch) can start: a plain root behavior, or
/// one paired with its interpreter factory. `Path` is where its event stack
/// accepts shutdown.
pub(crate) trait Launch<B: RootBehavior, Path>: Send + 'static {
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send;
}

impl<B, Path> Launch<B, Path> for B
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Path>,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<Self>, LaunchError>> + Send {
        let host = Arc::clone(&custody.host().spaces);
        start_root_on::<_, _, Path>(actor_name::<Self>(), self, host, keep_unread, custody)
    }
}

impl<B, Interpreter, Path> Launch<B, Path> for Interpreted<B, Interpreter>
where
    B: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Path>,
    Interpreter: InterpreterFactory + 'static,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send {
        let (behavior, host) = hosted(self, custody);
        start_root_on::<_, _, Path>(actor_name::<B>(), behavior, host, keep_unread, custody)
    }
}

/// One started root: its low-level endpoint and its lifecycle custody.
pub(crate) struct StartedRoot<B: RootBehavior> {
    pub(crate) endpoint: crate::local::endpoint::ActorRef<B::Protocol>,
    pub(crate) running: RunningActor,
    /// The control a Node export uses to stop this root.
    #[cfg(feature = "remote")]
    pub(crate) shutdown_control: Weak<ControlSender<B::Event>>,
}

/// Start one root behavior, whose outermost wrapper accepts shutdown, on the
/// application's own namespaces; `settle` settles its unread mailbox.
pub(crate) fn start_root<B>(
    actor: &'static str,
    behavior: B,
    settle: SettleUnread<B>,
    custody: &Custody,
) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    let host = Arc::clone(&custody.host().spaces);
    start_root_on::<_, _, Outermost>(actor, behavior, host, settle, custody)
}

/// Allocate, launch and publish one root behavior on `host`.
pub(crate) async fn start_root_on<B, Host, Path>(
    actor: &'static str,
    behavior: B,
    host: Arc<Host>,
    settle: SettleUnread<B>,
    custody: &Custody,
) -> Result<StartedRoot<B>, LaunchError>
where
    B: LaunchOn<Host> + ShutdownLane<Path>,
    Host: Send + Sync + 'static,
{
    let address = custody
        .host()
        .allocations
        .allocate()
        .map_err(LaunchError::Allocation)?;
    let RootActor {
        actor: endpoint,
        shutdown_control,
        task,
    } = behavior
        .launch(address, custody.host(), host)
        .await
        .map_err(launch_error)?;
    let (publication, retirement) = observe::pair();
    let reported = ReportedTask::report(task, publication, settle);
    let root = endpoint.clone();
    #[cfg(feature = "remote")]
    let export_control = shutdown_control.clone();
    let running = RunningActor {
        actor,
        address,
        termination: endpoint.termination_observation(),
        request_shutdown: Box::new(move || {
            <B as ShutdownLane<Path>>::request_shutdown(&root, &shutdown_control)
        }),
        retirement,
        join: Box::new(move |after| {
            let mut reported = reported;
            if let JoinAfter::Unwound = after {
                reported.request_retirement();
            }
            Box::pin(reported.join())
        }),
    };
    Ok(StartedRoot {
        endpoint,
        running,
        #[cfg(feature = "remote")]
        shutdown_control: export_control,
    })
}

fn launch_error<B: RootBehavior>(failure: SpawnError<B, ()>) -> LaunchError {
    match failure.into_refusal() {
        LaunchRefusal::Unallocated { behavior, reason } => {
            // A user destructor must not unwind application startup.
            let disposal = catch_unwind(AssertUnwindSafe(|| drop(behavior)));
            drop(disposal);
            LaunchError::Allocation(reason)
        }
        LaunchRefusal::Retired {
            phase,
            retirement_report,
            termination_notification,
        } => LaunchError::Actor {
            phase,
            retirement: retirement_report.with_failures(match termination_notification {
                Ok(()) => ActorFailureAssessment::NoFailuresFound,
                Err(_notification) => ActorFailureAssessment::FailuresFound,
            }),
        },
    }
}

/// Why one behavior did not start on the application runtime.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// The application's local address space is exhausted; nothing started.
    #[error("no local address could be allocated for the actor")]
    Allocation(#[source] AllocationRejection),
    /// The actor did not reach its running state.
    #[error("the actor failed to start: {phase:?}")]
    Actor {
        /// The startup phase that failed.
        phase: LaunchPhase,
        /// The runtime's joined assessment of the failed actor.
        retirement: ActorRetirementReport,
    },
}

impl LaunchError {
    pub(crate) fn of(self, actor: &'static str) -> StartupRefusal {
        match self {
            Self::Allocation(rejection) => StartupRefusal::Allocation { actor, rejection },
            Self::Actor { phase, retirement } => StartupRefusal::Actor {
                actor,
                phase,
                retirement,
            },
        }
    }
}

/// One registration's refusal before earlier registrations are retired.
pub(crate) enum StartupRefusal {
    Duplicate {
        actor: &'static str,
    },
    #[cfg(feature = "durable")]
    SharedStreamSpace {
        first: &'static str,
        second: &'static str,
    },
    Allocation {
        actor: &'static str,
        rejection: AllocationRejection,
    },
    Actor {
        actor: &'static str,
        phase: LaunchPhase,
        retirement: ActorRetirementReport,
    },
    NoWorkers {
        actor: &'static str,
    },
    Stopped {
        actor: &'static str,
    },
}

impl StartupRefusal {
    pub(crate) fn after_retiring(self, retired: Retired) -> StartupError {
        let started = retired.into_report();
        match self {
            Self::Duplicate { actor } => StartupError::DuplicateActor { actor, started },
            #[cfg(feature = "durable")]
            Self::SharedStreamSpace { first, second } => StartupError::SharedStreamSpace {
                first,
                second,
                started,
            },
            Self::Allocation { actor, rejection } => StartupError::Allocation {
                actor,
                rejection,
                started,
            },
            Self::Actor {
                actor,
                phase,
                retirement,
            } => StartupError::Actor {
                actor,
                phase,
                retirement,
                started,
            },
            Self::NoWorkers { actor } => StartupError::NoWorkers { actor, started },
            Self::Stopped { actor } => StartupError::Stopped { actor, started },
        }
    }
}

/// Why an application did not start.
///
/// Every variant names the registration that failed and carries the joined
/// evidence of the registrations that had started before it. A join failure
/// found while retiring them stays on its actor's
/// [`RetiredActor::join_error`](crate::RetiredActor::join_error).
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// `App::start` was awaited outside a Tokio runtime; nothing was started.
    #[error("the application was started outside a Tokio runtime")]
    NoRuntime(#[source] TryCurrentError),
    /// The same actor or aggregate type was registered twice; nothing was
    /// started.
    #[error("actor `{actor}` is registered more than once")]
    DuplicateActor {
        /// The registered actor's type name.
        actor: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// Two aggregates registered on the same store share one stream key space;
    /// nothing was started.
    #[cfg(feature = "durable")]
    #[error(
        "aggregates `{first}` and `{second}` share one stream key space; isolate each with `.family(..)` or `.namespace(..)`"
    )]
    SharedStreamSpace {
        /// The earlier aggregate's type name.
        first: &'static str,
        /// The conflicting aggregate's type name.
        second: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// The application's local address space is exhausted.
    #[error("no local address could be allocated for actor `{actor}`")]
    Allocation {
        /// The registered actor's type name.
        actor: &'static str,
        /// The exact allocation rejection.
        #[source]
        rejection: AllocationRejection,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// One actor did not reach its running state.
    #[error("actor `{actor}` failed to start: {phase:?}")]
    Actor {
        /// The registered actor's type name.
        actor: &'static str,
        /// The startup phase that failed.
        phase: LaunchPhase,
        /// The runtime's joined assessment of the failed actor.
        retirement: ActorRetirementReport,
        /// Joined evidence of the registrations started before this one.
        started: ShutdownReport,
    },
    /// A pool was registered with zero workers; nothing was started.
    #[error("actor `{actor}` was registered as a pool of zero workers")]
    NoWorkers {
        /// The registered actor's type name.
        actor: &'static str,
        /// Empty: the registrations are checked before anything starts.
        started: ShutdownReport,
    },
    /// A supervisor stopped before its actor became ready.
    #[error("the supervisor of actor `{actor}` stopped before the actor was ready")]
    Stopped {
        /// The registered actor's type name.
        actor: &'static str,
        /// Joined evidence of every started registration, this supervisor
        /// included.
        started: ShutdownReport,
    },
}
