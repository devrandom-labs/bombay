//! One application: registered actors on a shared local runtime.

mod actor;
#[cfg(feature = "durable")]
mod aggregate;
#[cfg(feature = "axum")]
mod http;
#[cfg(feature = "remote")]
pub(crate) mod node;
mod pool;
mod registration;
mod root;
mod supervision;

pub use crate::interface::{
    ActorInterface, ApplicationClient, ApplicationSender, ClientTargetError, ExternalActor,
    ExternalActorError, ExternalTarget,
};
pub use crate::local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use actor::{
    ActorRef, Answer, BehaviorOf, CallReply, LocalCallError, LocalClient, MessageOf, MethodActor,
    MethodCalls, ProtocolOf, RegisteredActor,
};
#[cfg(feature = "durable")]
pub use aggregate::{AggregateHosting, AggregateRegistration, HasAggregate, HostedAggregate};
#[cfg(feature = "axum")]
pub use http::ServeError;
pub use pool::Pooled;
pub use registration::{
    ActorRegistration, HasActor, LaunchError, Registration, Registrations, StartupError,
};
pub use supervision::Supervised;

use core::any::type_name;
use core::fmt;
use core::future::{Future, IntoFuture, poll_fn};
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::Poll;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use behavior::Protocol;
use behavior_actors::ShutdownRejection;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinError;

use crate::address::{ApplicationAddresses, MailAddr};
#[cfg(feature = "durable")]
use crate::durable::{IntoEventStore, StoreOf};
#[cfg(feature = "durable")]
use crate::entity::EntityHost;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::interface::call_target;
use crate::launch::ReportedJoin;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::local::reply::{ApplicationCallResult, Reply};
use crate::observe::Observation;
#[cfg(feature = "durable")]
use crate::terminal::RetiredFamily;
use crate::terminal::{
    ActorNotificationReceipts, RetiredActor, RetirementNotificationError, ShutdownReport,
    UnreadMail,
};
use crate::termination::{
    ActorFailureAssessment, ActorRetirementReport, RetirementAssessment, Termination,
};
use crate::topology::AppSpaces;
use registration::{Launch, SelectActor, StartRegistrations};
use root::{RootBehavior, RootHost};

/// An application under construction: the actors and aggregates it will run
/// and, with the `durable` feature, the store its aggregates live in.
///
/// Each [`actor`](Self::actor) call extends the type, so the started
/// [`RunningApp`] looks every registration up at compile time.
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let app = bombay::App::new().start().await?;
/// app.shutdown().await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "an application runs nothing until it is started"]
pub struct App<Actors = (), Store = ()> {
    actors: Actors,
    store: Store,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    #[cfg(feature = "durable")]
    host_identity: Option<Arc<HostIdentity>>,
}

impl App {
    /// Begin an application with no actors and the default mailbox capacity.
    pub fn new() -> Self {
        Self {
            actors: (),
            store: (),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            #[cfg(feature = "durable")]
            host_identity: None,
        }
    }
}

#[cfg(feature = "durable")]
impl<Actors> App<Actors> {
    /// Host this application's aggregates on one Mnesis event store.
    ///
    /// Accepts a raw backend such as `InMemoryStore`, a `mnesis_store::Store`,
    /// or a [`StoreConfig`](crate::durable::StoreConfig) for a custom codec,
    /// capacity or shared [`Namespace`](crate::durable::Namespace). When more
    /// than one aggregate is registered on the same store, give each its own
    /// family name with [`Hosted::family`](crate::durable::Hosted::family) (or
    /// its own [`Hosted::namespace`](crate::durable::Hosted::namespace)).
    /// `Kind` is always inferred.
    pub fn store<S, Kind>(self, store: S) -> App<Actors, StoreOf<S, Kind>>
    where
        S: IntoEventStore<Kind>,
    {
        App {
            actors: self.actors,
            store: store.into_config().configure(),
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            host_identity: self.host_identity,
        }
    }
}

impl<Actors, Store> App<Actors, Store> {
    /// Bound every actor mailbox this application creates.
    pub const fn mailbox_capacity(mut self, capacity: MailboxCapacity) -> Self {
        self.mailbox_capacity = capacity;
        self
    }

    /// Establish one external mailbox that receives protocol `P`, before the
    /// application starts.
    ///
    /// Use it when a registered actor or an outgoing client needs the
    /// mailbox's recipient at construction. It has the mailbox capacity
    /// selected so far and belongs to the application this value starts.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(&self.allocations, self.mailbox_capacity)
    }

    /// Register one actor, pool, supervised actor or, after `App::store`,
    /// one `#[mnesis::aggregate]`.
    ///
    /// Registrations start in call order and retire in reverse order. An
    /// aggregate is hosted as one serialized actor per ID, activated on its
    /// first call. `Kind` is always inferred.
    pub fn actor<R, Kind>(self, registration: R) -> App<(R::Entry, Actors), Store>
    where
        R: Registration<Store, Kind>,
    {
        App {
            actors: (registration.entry(&self.store), self.actors),
            store: self.store,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            #[cfg(feature = "durable")]
            host_identity: self.host_identity,
        }
    }
}

impl<Actors: Registrations, Store> App<Actors, Store> {
    /// Start every registration in order on the current Tokio runtime.
    ///
    /// # Errors
    /// Returns [`StartupError::NoRuntime`] outside a Tokio runtime, or the
    /// first registration that did not start. A repeated actor or aggregate
    /// type, or a pool of zero workers, is refused before anything starts.
    /// Otherwise everything that had already started is shut down and joined
    /// before this returns; its evidence travels in the error.
    pub async fn start(self) -> Result<RunningApp<Actors, Store>, StartupError> {
        #[cfg_attr(
            not(feature = "durable"),
            expect(
                unused_variables,
                reason = "only hosted aggregate families run on the executor"
            )
        )]
        let executor = Handle::try_current().map_err(StartupError::NoRuntime)?;
        let (stop, _unobserved) = watch::channel(false);
        let mut custody = Custody {
            #[cfg(feature = "durable")]
            entities: EntityHost {
                allocations: self.allocations.clone(),
                executor,
                mailbox_capacity: self.mailbox_capacity,
                #[cfg(feature = "durable")]
                identity: self.host_identity,
            },
            host: RootHost {
                spaces: Arc::new(AppSpaces::default()),
                allocations: self.allocations,
                mailbox_capacity: self.mailbox_capacity,
            },
            actors: Vec::new(),
            #[cfg(feature = "durable")]
            families: Vec::new(),
            stop,
        };
        if let Err(refusal) = self.actors.check() {
            return Err(refusal.after_retiring(custody.retire().await));
        }
        let actors = match self.actors.start(&mut custody).await {
            Ok(actors) => actors,
            Err(refusal) => return Err(refusal.after_retiring(custody.retire().await)),
        };
        Ok(RunningApp {
            custody,
            actors,
            store: PhantomData,
        })
    }
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

impl<Actors, Store> fmt::Debug for App<Actors, Store> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("App")
            .field("actors", &type_name::<Actors>())
            .field("store", &type_name::<Store>())
            .field("mailbox_capacity", &self.mailbox_capacity)
            .finish_non_exhaustive()
    }
}

type ShutdownRequest = Box<dyn Fn() -> Result<(), ShutdownRejection> + Send + Sync>;
#[cfg(feature = "durable")]
pub(crate) type FamilyRetiring =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = RetiredFamily> + Send>> + Send + Sync>;
type ActorJoin =
    Box<dyn FnOnce(JoinAfter) -> Pin<Box<dyn Future<Output = ReportedJoin> + Send>> + Send + Sync>;

/// How the actor being joined was asked to stop.
pub(crate) enum JoinAfter {
    /// Its shutdown request was submitted or found it already stopping.
    ShutdownRequest,
    /// Its shutdown request unwound, which proves no submission; the join
    /// requests owner cancellation so it cannot wait forever.
    Unwound,
}

/// One started registration's lifecycle custody.
pub(crate) struct RunningActor {
    pub(crate) actor: &'static str,
    pub(crate) address: MailAddr,
    pub(crate) request_shutdown: ShutdownRequest,
    pub(crate) termination: Observation<Termination<MailAddr>>,
    pub(crate) retirement: Observation<ActorRetirementReport>,
    pub(crate) join: ActorJoin,
}

/// The runtime resources and lifecycle custody of one application, whatever
/// it registered.
pub(crate) struct Custody {
    host: RootHost,
    /// What every hosted aggregate family runs on.
    #[cfg(feature = "durable")]
    entities: EntityHost,
    /// Every started root in start order; retirement walks it backwards.
    actors: Vec<RunningActor>,
    /// Every hosted aggregate family in start order; retires after every actor.
    #[cfg(feature = "durable")]
    families: Vec<FamilyRetiring>,
    /// Latched once any `StopHandle` requests the stop.
    stop: watch::Sender<bool>,
}

impl Custody {
    pub(crate) const fn host(&self) -> &RootHost {
        &self.host
    }

    #[cfg(feature = "durable")]
    pub(crate) const fn entities(&self) -> &EntityHost {
        &self.entities
    }

    /// Own one started root's lifecycle.
    pub(crate) fn track(&mut self, actor: RunningActor) {
        self.actors.push(actor);
    }

    /// Own one hosted aggregate family's retirement.
    #[cfg(feature = "durable")]
    pub(crate) fn retire_family(&mut self, retire: FamilyRetiring) {
        self.families.push(retire);
    }

    /// Cancel every actor, as dropping the application does, then wait until
    /// each published its retirement and every family retired.
    #[cfg(feature = "remote")]
    fn surrender(self) -> impl Future<Output = ()> + Send + 'static {
        #[cfg(feature = "durable")]
        let families = self.families;
        let actors = self.actors;
        let retirements: Vec<_> = actors
            .iter()
            .map(|running| running.retirement.clone())
            .collect();
        // Dropping an actor's join requests its owner cancellation.
        drop(actors);
        async move {
            for retirement in retirements {
                let _retired: ActorRetirementReport = retirement.await;
            }
            #[cfg(feature = "durable")]
            for retire in families.into_iter().rev() {
                drop(retire().await);
            }
        }
    }

    async fn retire(self) -> Retired {
        let mut rows = Vec::with_capacity(self.actors.len());
        let mut unjoined = None;
        for running in self.actors.into_iter().rev() {
            // A registered mailbox waker can unwind the request; the actor is
            // still joined and every earlier actor still retires.
            let (request, after) = match catch_unwind(AssertUnwindSafe(|| {
                (running.request_shutdown)()
            })) {
                // Already stopping or stopped is the state this request asks for.
                Ok(
                    Ok(())
                    | Err(ShutdownRejection::AlreadyStopping | ShutdownRejection::AlreadyStopped),
                ) => (
                    ActorFailureAssessment::NoFailuresFound,
                    JoinAfter::ShutdownRequest,
                ),
                Err(_waker_panic) => (ActorFailureAssessment::FailuresFound, JoinAfter::Unwound),
            };
            let ReportedJoin {
                joined,
                notifications,
                unread,
            } = (running.join)(after).await;
            let published = running.retirement.try_get();
            let (disposal, join_error) = match joined {
                Ok(Ok(())) => (ActorFailureAssessment::NoFailuresFound, None),
                Ok(Err(actor_task)) => (ActorFailureAssessment::FailuresFound, Some(actor_task)),
                Err(error) if published.is_none() && unjoined.is_none() => {
                    unjoined = Some(Unjoined {
                        actor: running.actor,
                        address: running.address,
                        error,
                    });
                    (ActorFailureAssessment::FailuresFound, None)
                }
                Err(error) => (ActorFailureAssessment::FailuresFound, Some(error)),
            };
            let retirement = published
                .unwrap_or_else(|| {
                    ActorRetirementReport::new(
                        RetirementAssessment::NotEstablished,
                        ActorFailureAssessment::Incomplete,
                    )
                })
                .with_failures(disposal.combine(request));
            let notifications = notifications.unwrap_or_else(|error| ActorNotificationReceipts {
                termination: Err(RetirementNotificationError::ReceiptClosed {
                    error: error.clone(),
                }),
                retirement: Err(RetirementNotificationError::ReceiptClosed { error }),
            });
            rows.push(RetiredActor::new(
                running.actor,
                running.address,
                retirement,
                notifications,
                unread.unwrap_or_else(|_lost| UnreadMail::lost()),
                join_error,
            ));
        }
        rows.reverse();
        let report = ShutdownReport::new(rows);
        // Families retire after every actor that could still address them.
        #[cfg(feature = "durable")]
        let report = {
            let mut families = Vec::with_capacity(self.families.len());
            for retire in self.families.into_iter().rev() {
                families.push(retire().await);
            }
            families.reverse();
            report.with_families(families)
        };
        Retired { report, unjoined }
    }
}

/// A started application: typed access to its actors and its shutdown.
///
/// Dropping this value without [`shutdown`](Self::shutdown) cancels every
/// actor without waiting for retirement.
#[must_use = "a running application retires its actors only through shutdown"]
pub struct RunningApp<Actors: Registrations = (), Store = ()> {
    custody: Custody,
    actors: <Actors as StartRegistrations>::Running,
    store: PhantomData<fn() -> Store>,
}

/// A cloneable request to stop a running application's serving loop.
///
/// Requesting a stop resolves [`RunningApp::stopped`]; it does not itself
/// shut any actor down.
#[derive(Clone, Debug)]
pub struct StopHandle {
    requested: watch::Sender<bool>,
}

impl StopHandle {
    /// Request the stop. The request is latched: every waiter, earlier or
    /// later, observes it.
    pub fn stop(&self) {
        self.requested.send_replace(true);
    }
}

impl<Actors: Registrations, Store> RunningApp<Actors, Store> {
    /// The typed reference of registered actor `A`.
    ///
    /// Name the actor in the binding and the compiler infers the rest:
    ///
    /// ```
    /// # use bombay::prelude::*;
    /// # #[derive(Default)]
    /// # struct Counter {
    /// #     value: u64,
    /// # }
    /// # #[bombay::actor]
    /// # impl Counter {
    /// #     const fn value(&self) -> u64 {
    /// #         self.value
    /// #     }
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let app = App::new().actor(Counter::default()).start().await?;
    /// let counter: ActorRef<Counter> = app.actor();
    /// assert_eq!(counter.value().await?, 0);
    /// # app.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// `Index`, the position of `A` among the registrations, is always
    /// inferred, so the turbofish form is `app.actor::<Counter, _>()`.
    /// Looking up an actor the application did not register does not compile.
    #[must_use]
    pub fn actor<A, Index>(&self) -> ActorRef<A>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
    {
        ActorRef::new(
            <Actors as SelectActor<A, Index>>::started(&self.actors)
                .client
                .clone(),
        )
    }

    /// Call one actor recipient and wait for its
    /// correlated answer.
    ///
    /// Polling allocates one fresh caller identity before `build` receives the
    /// attempt's [`Reply`]. The call stays pending while the responder retains
    /// the token; select a deadline with `tokio::time::timeout`, whose expiry
    /// proves nothing about execution.
    ///
    /// # Errors
    /// Returns the uninvoked builder on allocation exhaustion, the target's
    /// own admission refusal with the complete original command, or
    /// [`crate::CallError::Declined`].
    pub fn call_to<'call, Target, Value, Build>(
        &'call self,
        target: &'call Target,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, Target::Error>>
    + Send
    + use<'call, Actors, Store, Target, Value, Build>
    where
        Target: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> Target::Message + Send,
    {
        call_target(&self.custody.host.allocations, target, build)
    }

    /// A cloneable handle that requests this application's stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle {
            requested: self.custody.stop.clone(),
        }
    }

    /// Wait until a [`StopHandle`] requests a stop or any registered actor
    /// terminates.
    ///
    /// The owner of this application then calls [`shutdown`](Self::shutdown).
    /// Any number of waiters, before or after the stop request, all resolve.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + use<Actors, Store> {
        let mut requested = self.custody.stop.subscribe();
        let mut terminations: Vec<_> = self
            .custody
            .actors
            .iter()
            .map(|running| running.termination.clone().into_future())
            .collect();
        async move {
            let terminated = poll_fn(move |context| {
                if terminations
                    .iter_mut()
                    .any(|termination| Pin::new(termination).poll(context).is_ready())
                {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            tokio::select! {
                // Dropping the application closes the channel, which also
                // ends the wait.
                _requested = requested.wait_for(|stopped| *stopped) => {}
                () = terminated => {}
            }
        }
    }

    /// Establish one external mailbox that receives protocol `P`.
    ///
    /// Use it as the reply or customer address of a raw message protocol.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(
            &self.custody.host.allocations,
            self.custody.host.mailbox_capacity,
        )
    }

    /// Request shutdown of every actor in reverse registration order and
    /// join each before requesting the next.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed, or
    /// [`ShutdownError::Unclean`] when any actor retired with failures or
    /// without established retirement. Both carry the complete report.
    pub async fn shutdown(self) -> Result<(), ShutdownError> {
        let report = self.shutdown_with_report().await?;
        let assessment = report.assessment();
        if assessment.retirement() == RetirementAssessment::Established
            && assessment.failures() == ActorFailureAssessment::NoFailuresFound
        {
            Ok(())
        } else {
            Err(ShutdownError::Unclean { report })
        }
    }

    /// Shut down like [`shutdown`](Self::shutdown) and return every actor's
    /// joined evidence, including failures, for the caller to judge.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed.
    pub async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        let Retired { report, unjoined } = self.custody.retire().await;
        match unjoined {
            None => Ok(report),
            Some(Unjoined { actor, error, .. }) => Err(ShutdownError::Unjoined {
                actor,
                error,
                report,
            }),
        }
    }

    #[cfg(any(feature = "remote", all(test, feature = "durable")))]
    pub(crate) const fn host(&self) -> &RootHost {
        &self.custody.host
    }

    /// Surrender this application: cancel its actors and join them without a
    /// shutdown request.
    #[cfg(feature = "remote")]
    pub(crate) fn surrender(self) -> impl Future<Output = ()> + Send + 'static {
        self.custody.surrender()
    }

    /// Start one more behavior on the running application.
    ///
    /// For a behavior whose type is impractical to name for [`Self::actor`],
    /// such as a pool or supervisor template built from closures. A behavior
    /// that sends external requests launches as
    /// `behavior.with_interpreter(factory)`. The returned endpoint is its
    /// only handle. The actor retires with the application, before every
    /// actor started earlier.
    ///
    /// # Errors
    /// Returns [`LaunchError`] when the actor did not start. The application
    /// keeps running.
    #[allow(
        private_bounds,
        reason = "the runtime alone decides which behaviors it can launch"
    )]
    pub async fn launch<Launched, B, Path>(
        &mut self,
        behavior: Launched,
    ) -> Result<Endpoint<B::Protocol>, LaunchError>
    where
        Launched: Launch<B, Path>,
        B: RootBehavior,
    {
        let root = behavior.start(&self.custody).await?;
        self.custody.track(root.running);
        Ok(root.endpoint)
    }
}

impl<Actors: Registrations, Store> fmt::Debug for RunningApp<Actors, Store> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.custody.actors.iter().map(|running| running.actor))
            .finish()
    }
}

struct Unjoined {
    actor: &'static str,
    address: MailAddr,
    error: JoinError,
}

/// Every started actor's joined evidence after one retirement pass.
pub(crate) struct Retired {
    report: ShutdownReport,
    unjoined: Option<Unjoined>,
}

impl Retired {
    /// The report with every join failure on its actor's row.
    pub(crate) fn into_report(self) -> ShutdownReport {
        let Self {
            mut report,
            unjoined,
        } = self;
        if let Some(Unjoined { address, error, .. }) = unjoined {
            report.restore_join_error(address, error);
        }
        report
    }
}

/// Why a running application did not shut down cleanly.
#[derive(Debug, thiserror::Error)]
pub enum ShutdownError {
    /// The runtime lost an actor's join before any retirement evidence existed.
    #[error("actor `{actor}` could not be joined and left no retirement evidence")]
    Unjoined {
        /// The registered actor's type name.
        actor: &'static str,
        /// The runtime's original join failure.
        #[source]
        error: JoinError,
        /// Every actor's evidence, including the unjoined actor's incomplete row.
        report: ShutdownReport,
    },
    /// An actor retired with failures or without established retirement.
    #[error("the application retired with failures or without established retirement")]
    Unclean {
        /// Every actor's joined evidence.
        report: ShutdownReport,
    },
}

pub(crate) fn actor_name<A>() -> &'static str {
    type_name::<A>()
}
