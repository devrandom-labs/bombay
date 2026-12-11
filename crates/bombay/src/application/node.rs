//! One application associated with one freshly opened native runtime.

use core::any::{Any, type_name};
use core::fmt;
use core::future::{Future, poll_fn};
use core::marker::PhantomData;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Weak};

use behavior::{Behavior, Never, Protocol};
use communication::ControlSender;
use futures_util::FutureExt;
use futures_util::future::Shared;
use tokio::runtime::{Handle, TryCurrentError};
use tokio::sync::oneshot;

use super::actor::{BehaviorOf, ProtocolOf, RegisteredActor};
use super::families::FamilyDeclarations;
use super::registration::{HasActor, Registrations, SelectActor};
use super::{App, RunningApp, ShutdownError, StartupError};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::domain::placement::Holder;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::interface::{ApplicationHandle, InstalledFamilies};
use crate::local::endpoint::ActorRef as Endpoint;
use crate::observe::Observation;
use crate::ports::identity::{IdentityStartupError, RuntimeSessionId};
pub use crate::remote_adapter::NodeCloseError;
use crate::remote_adapter::identity::{IdentityPreflight, NodeIdentity};
use crate::remote_adapter::{
    Exports as ActorExports, IdentityDeployment, Network, NodeStartupRefusal, TransportSession,
};
use crate::terminal::ShutdownReport;
use crate::termination::ActorRetirementReport;

type Panic = Box<dyn Any + Send>;

/// The handle a Node binding receives: registered actor `Actor` is the export root.
pub type NodeHandle<Actor> =
    ApplicationHandle<ProtocolOf<Actor>, <BehaviorOf<Actor> as Behavior>::Event, InstalledFamilies>;

/// One registered actor's endpoint, shutdown control and retirement, kept for its Node exports.
pub(crate) struct ExportRoot<Actor: RegisteredActor> {
    pub(crate) endpoint: Endpoint<ProtocolOf<Actor>>,
    pub(crate) shutdown_control: Weak<ControlSender<<BehaviorOf<Actor> as Behavior>::Event>>,
    pub(crate) retirement: Observation<ActorRetirementReport>,
}

/// The handle of export root `Actor`, or `None` when `Actor` runs as a pool
/// or under a supervisor rather than as a single actor.
fn node_handle<Actor, Index, Actors, Families>(
    application: &RunningApp<Actors, Families>,
    cleanup: Shared<oneshot::Receiver<()>>,
) -> Option<NodeHandle<Actor>>
where
    Actor: RegisteredActor,
    Actors: HasActor<Actor, Index>,
    Families: FamilyDeclarations,
{
    let root = <Actors as SelectActor<Actor, Index>>::started(&application.actors)
        .export
        .as_ref()?;
    let mut receptionists = HashMap::new();
    Families::publish(&application.families, &mut receptionists);
    let host = application.host();
    Some(ApplicationHandle::new(
        root.endpoint.clone(),
        root.shutdown_control.clone(),
        root.retirement.clone(),
        host.allocations.clone(),
        host.mailbox_capacity,
        InstalledFamilies::new(Arc::new(receptionists)),
        Some(cleanup),
    ))
}

#[cfg(feature = "durable")]
fn hosted<Actors, Families>(
    mut application: App<Actors, Families>,
    identity: Option<&NodeIdentity>,
) -> App<Actors, Families> {
    application.host_identity = identity.map(|identity| {
        Arc::new(HostIdentity {
            deployment: identity.deployment().clone(),
            holder: Holder {
                node: identity.host().clone(),
                runtime: identity.runtime().clone(),
            },
        })
    });
    application
}

enum Binding<Call, Receipt> {
    Uninvoked(Call),
    Invoked(Option<Receipt>),
}

struct IdentityStartup<'node> {
    configured: Option<&'node NodeIdentity>,
    outcome: &'node mut Option<Result<(), IdentityStartupError>>,
}

async fn start_exports<'exports, RootProtocol, Event, Exports, BindingFn, Targets, BindError>(
    binding: &mut Option<Binding<BindingFn, Result<Targets, BindError>>>,
    exports: &'exports mut Exports,
    session: &TransportSession,
    identity: IdentityStartup<'_>,
    application: &ApplicationHandle<RootProtocol, Event, InstalledFamilies>,
) -> Result<
    impl Future<Output = ()>
    + use<'exports, RootProtocol, Event, Exports, BindingFn, Targets, BindError>,
    (),
>
where
    RootProtocol: Protocol<Addr = MailAddr>,
    BindingFn: AsyncFnOnce(
        &ApplicationHandle<RootProtocol, Event, InstalledFamilies>,
    ) -> Result<Targets, BindError>,
    Exports: ActorExports<RootProtocol, Event, InstalledFamilies, Targets>,
{
    let joined = application
        .cleanup()
        .expect("Node binding receives its actual Application cleanup observation");
    let call = match binding.take() {
        Some(Binding::Uninvoked(call)) => call,
        Some(Binding::Invoked(_)) | None => {
            unreachable!("the Application declaration issues its binding once")
        }
    };
    *binding = Some(Binding::Invoked(None));
    {
        let invocation = pin!(call(application));
        let receipt = invocation.await;
        // Disposal can panic after the future has returned its receipt.
        *binding = Some(Binding::Invoked(Some(receipt)));
    }
    let Some(Binding::Invoked(Some(Ok(targets)))) = binding.as_ref() else {
        return Err(());
    };
    let mut preflight = IdentityPreflight::new(identity.configured);
    let controls = exports.preflight(application, targets, &mut Vec::new(), &mut preflight);
    *identity.outcome = preflight.outcome(&controls);
    let controls = controls?;
    session.declare(exports).await?;
    Ok(exports.serve(controls, session.runtime(), joined))
}

/// Unwinds acquired while polling and disposing one execution's futures.
#[derive(Default)]
struct Unwinds {
    /// The first polling unwind ends the execution, so one slot holds every one.
    poll: Option<Panic>,
    disposals: Vec<Panic>,
}

impl Unwinds {
    /// Await `operation` and dispose of it, holding either unwind as a value.
    async fn contain<Operation: Future>(
        &mut self,
        operation: Operation,
    ) -> Option<Operation::Output> {
        let mut operation = Box::pin(operation);
        let output = AssertUnwindSafe(operation.as_mut()).catch_unwind().await;
        self.dispose(operation);
        match output {
            Ok(output) => Some(output),
            Err(unwind) => {
                self.poll = Some(unwind);
                None
            }
        }
    }

    fn dispose<Disposed>(&mut self, disposed: Disposed) {
        self.disposals
            .extend(catch_unwind(AssertUnwindSafe(|| drop(disposed))).err());
    }
}

/// Export serving polled beside the application until it finishes or unwinds.
struct Serving<'node, Run> {
    run: Option<Pin<Box<Run>>>,
    unwinds: &'node mut Unwinds,
}

impl<Run: Future<Output = ()>> Serving<'_, Run> {
    /// Poll serving once. A finished or unwound run is disposed here and never polled again.
    fn poll_run(&mut self, context: &mut Context<'_>) -> Poll<()> {
        let Some(run) = self.run.as_mut() else {
            return Poll::Ready(());
        };
        match catch_unwind(AssertUnwindSafe(|| run.as_mut().poll(context))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(())) => {}
            Err(unwind) => self.unwinds.poll = Some(unwind),
        }
        self.stop();
        Poll::Ready(())
    }

    fn stop(&mut self) {
        if let Some(run) = self.run.take() {
            self.unwinds.dispose(run);
        }
    }

    /// Run the supplied work while the exports serve. An unwind of either ends both.
    async fn beside_work<Work, Output, Actors, Families>(
        &mut self,
        work: Work,
        application: &RunningApp<Actors, Families>,
    ) -> NodeWork<Work, Output>
    where
        Work: AsyncFnOnce(&RunningApp<Actors, Families>) -> Output,
        Actors: Registrations,
        Families: FamilyDeclarations,
    {
        let mut running =
            Box::pin(AssertUnwindSafe(async move { work(application).await }).catch_unwind());
        let completed = poll_fn(|context| {
            if let Poll::Ready(completed) = running.as_mut().poll(context) {
                return Poll::Ready(Some(completed));
            }
            let (Poll::Ready(()) | Poll::Pending) = self.poll_run(context);
            if self.unwinds.poll.is_some() {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        })
        .await;
        self.unwinds.dispose(running);
        match completed {
            Some(Ok(output)) => NodeWork::Completed(output),
            Some(Err(unwind)) => {
                self.unwinds.poll = Some(unwind);
                self.stop();
                NodeWork::Interrupted
            }
            None => NodeWork::Interrupted,
        }
    }

    /// Join the application's shutdown while the exports settle their accepted requests.
    async fn beside_shutdown<Actors: Registrations, Families: FamilyDeclarations>(
        &mut self,
        application: RunningApp<Actors, Families>,
    ) -> Result<ShutdownReport, ShutdownError> {
        let mut retiring = pin!(application.shutdown_with_report());
        poll_fn(|context| {
            let (Poll::Ready(()) | Poll::Pending) = self.poll_run(context);
            retiring.as_mut().poll(context)
        })
        .await
    }

    /// Wait until serving has observed the joined application and finished.
    async fn finished(&mut self) {
        poll_fn(|context| self.poll_run(context)).await;
    }
}

/// One declared application and its fresh owned native Session.
///
/// Register actors and Entity families on [`App`] before opening. Node issues
/// that declaration once; it adds no actor lifecycle or replacement policy.
/// Dropping an entire operation is surrender, not a joined retirement fact.
/// `Actors` and `Families` are the declared [`App`]'s registrations and
/// Entity families.
pub struct Node<
    Actor = (),
    Exports = (),
    BindingFn = (),
    BindResult = Never,
    Actors = (),
    Families = (),
> {
    application: Option<App<Actors, Families>>,
    session: TransportSession,
    identity: Option<Box<NodeIdentity>>,
    identity_startup: Option<Result<(), IdentityStartupError>>,
    exports: Exports,
    binding: Option<Binding<BindingFn, BindResult>>,
    closed: Option<Result<(), NodeCloseError>>,
    unwinds: Unwinds,
    withdrawal_poll_panic: Option<Panic>,
    withdrawal_disposal_panic: Option<Panic>,
    actor: PhantomData<fn() -> Actor>,
}

impl<Actor, Exports, BindingFn, BindResult, Actors, Families> fmt::Debug
    for Node<Actor, Exports, BindingFn, BindResult, Actors, Families>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let application = match &self.application {
            Some(_) => "declared",
            None => "declaration transferred",
        };
        formatter
            .debug_struct("Node")
            .field("application", &application)
            .finish_non_exhaustive()
    }
}

/// What became of the work supplied to one Node execution.
pub enum NodeWork<Work, Output> {
    /// The work ran to completion.
    Completed(Output),
    /// The binding or the export declaration was refused, or its startup unwound; the
    /// original callable was never invoked. [`Node::into_parts`] holds the refusal.
    NotInvoked(Work),
    /// The work or the export serving unwound while being polled, which ended the work.
    /// [`NodeParts::execution_poll_panic`] holds the original payload.
    Interrupted,
}

impl<Work, Output> fmt::Debug for NodeWork<Work, Output> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Completed(_) => "Completed",
            Self::NotInvoked(_) => "NotInvoked",
            Self::Interrupted => "Interrupted",
        })
    }
}

/// One Node execution: the supplied work and the application's joined shutdown.
#[must_use]
pub struct NodeRun<Work, Output> {
    /// What became of the supplied work.
    pub work: NodeWork<Work, Output>,
    /// The application's shutdown, exactly as [`RunningApp::shutdown_with_report`] returned it.
    pub shutdown: Result<ShutdownReport, ShutdownError>,
}

impl<Work, Output> fmt::Debug for NodeRun<Work, Output> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeRun")
            .field("work", &self.work)
            .field("shutdown", &self.shutdown)
            .finish()
    }
}

/// Execution did not run the supplied work; the original callable is returned.
#[derive(thiserror::Error)]
pub enum NodeExecutionRefusal<Work> {
    /// This Node already transferred its one application declaration.
    #[error("the Node application declaration was already transferred")]
    ExecutionIssued { work: Work },
    /// The native Session is closed; the application declaration stays on this Node.
    #[error("the Node session is closed")]
    SessionClosed { work: Work },
    /// The host is absent; the application declaration stays on this Node.
    #[error("the Node execution requires an entered Tokio runtime: {cause}")]
    Host {
        work: Work,
        #[source]
        cause: TryCurrentError,
    },
    /// The application did not start. Everything it had started is joined in the cause.
    #[error("the Node application did not start: {cause}")]
    Startup {
        work: Work,
        #[source]
        cause: StartupError,
    },
    /// The exported actor is registered as a pool or under a supervisor, not as
    /// a single actor. The application was started and then shut down without
    /// invoking the binding.
    #[error("actor `{actor}` is not registered for export by the Node application")]
    Unregistered {
        work: Work,
        /// The exported actor's type name.
        actor: &'static str,
        /// The started application's joined shutdown.
        shutdown: Result<ShutdownReport, ShutdownError>,
    },
}

impl<Work> fmt::Debug for NodeExecutionRefusal<Work> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExecutionIssued { .. } => formatter
                .debug_struct("ExecutionIssued")
                .finish_non_exhaustive(),
            Self::SessionClosed { .. } => formatter
                .debug_struct("SessionClosed")
                .finish_non_exhaustive(),
            Self::Host { cause, .. } => formatter
                .debug_struct("Host")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Startup { cause, .. } => formatter
                .debug_struct("Startup")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Unregistered {
                actor, shutdown, ..
            } => formatter
                .debug_struct("Unregistered")
                .field("actor", actor)
                .field("shutdown", shutdown)
                .finish_non_exhaustive(),
        }
    }
}

/// Error opening a Node with an identity deployment, retaining all inputs.
#[derive(thiserror::Error)]
#[error("{cause}")]
pub struct IdentityNodeOpenError<Actors = (), Families = ()> {
    /// The original unopened application declaration.
    pub application: App<Actors, Families>,
    /// The original native network settings.
    pub network: Network,
    /// The original identity deployment configuration.
    pub deployment: IdentityDeployment,
    /// The observed startup refusal.
    #[source]
    pub cause: NodeStartupRefusal,
}

impl<Actors, Families> fmt::Debug for IdentityNodeOpenError<Actors, Families> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IdentityNodeOpenError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

/// The original inputs and observed refusal from opening a native Node.
#[derive(thiserror::Error)]
#[error("{cause}")]
pub struct NodeOpenError<Actors = (), Families = ()> {
    /// The original unopened application declaration.
    pub application: App<Actors, Families>,
    /// The original native network settings.
    pub network: Network,
    /// The observed startup refusal.
    #[source]
    pub cause: NodeStartupRefusal,
}

impl<Actors, Families> fmt::Debug for NodeOpenError<Actors, Families> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeOpenError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl<Actors, Families> App<Actors, Families> {
    /// Open one private network connection for this application.
    ///
    /// Network inputs explicitly supply each direction, its credentials, deployment
    /// roots and query capacity. Native configuration and fresh identity stay private.
    /// Successful startup transfers this declaration; every refusal returns the
    /// original application and Network. Cancelling the entire opening surrenders
    /// those owned inputs. Native timeout/retry defaults establish no readiness or
    /// bounded startup guarantee.
    ///
    /// Dropping this future requests cancellation of the native start. The SDK then
    /// tears it down in a detached task, so resources are released after the drop
    /// returns, not during it. A handshake already in progress is still finished,
    /// so the opening, its socket and a peer's listener can live until the
    /// transport's open timeout (10 s by SDK default). A panic inside the native
    /// open task arrives as
    /// [`NodeStartupRefusal::Open`] rather than unwinding the caller.
    ///
    /// # Errors
    /// Returns the original application and Network with the actual mapping, host
    /// or native opening cause. Outer diagnostics omit credentials and native causes.
    #[expect(
        clippy::result_large_err,
        reason = "return the actual application and Network without boxing originals"
    )]
    pub async fn open_node(
        self,
        network: Network,
    ) -> Result<Node<(), (), (), Never, Actors, Families>, NodeOpenError<Actors, Families>> {
        match TransportSession::open(&network).await {
            Ok(session) => Ok(self.with_session(session, None)),
            Err(cause) => Err(NodeOpenError {
                application: self,
                network,
                cause,
            }),
        }
    }

    /// Open a fresh native Node and configure its identity deployment.
    ///
    /// The actual native session supplies the runtime ID. Before declaration,
    /// each attached endpoint must agree with the deployment assurance and
    /// bind its local actor to this application. Replay and sender sequences
    /// belong to the fresh runtime and are shared by composed endpoints.
    ///
    /// Cancellation and open-task panics behave as in [`Self::open_node`].
    ///
    /// # Errors
    /// Returns the original startup inputs and the observed refusal.
    #[expect(
        clippy::result_large_err,
        reason = "retain the application, Network and deployment on startup refusal"
    )]
    pub async fn open_identity_node(
        self,
        network: Network,
        deployment: IdentityDeployment,
    ) -> Result<Node<(), (), (), Never, Actors, Families>, IdentityNodeOpenError<Actors, Families>>
    {
        let session = match TransportSession::open(&network).await {
            Ok(session) => session,
            Err(cause) => {
                return Err(IdentityNodeOpenError {
                    application: self,
                    network,
                    deployment,
                    cause,
                });
            }
        };
        let native_runtime = Box::<str>::from(session.runtime().as_str());
        match RuntimeSessionId::try_from(native_runtime) {
            Ok(runtime) => Ok(self.with_session(
                session,
                Some(Box::new(NodeIdentity::new(deployment, runtime))),
            )),
            Err(_) => Err(IdentityNodeOpenError {
                application: self,
                network,
                deployment,
                cause: NodeStartupRefusal::Unsupported {
                    field: "runtime_id",
                },
            }),
        }
    }

    fn with_session(
        self,
        session: TransportSession,
        identity: Option<Box<NodeIdentity>>,
    ) -> Node<(), (), (), Never, Actors, Families> {
        Node {
            application: Some(self),
            session,
            identity,
            identity_startup: None,
            exports: (),
            binding: None,
            closed: None,
            unwinds: Unwinds::default(),
            withdrawal_poll_panic: None,
            withdrawal_disposal_panic: None,
            actor: PhantomData,
        }
    }
}

/// An issued application whose binding observes its joined cleanup.
///
/// Surrendering the operation that holds it cancels every actor, as dropping
/// the application does, and then, on the entered Tokio runtime, joins them
/// and publishes the cleanup the binding observes.
struct Surrenderable<Actors: Registrations, Families: FamilyDeclarations> {
    application: Option<RunningApp<Actors, Families>>,
    cleaned: Option<oneshot::Sender<()>>,
}

impl<Actors: Registrations, Families: FamilyDeclarations> Surrenderable<Actors, Families> {
    fn running(&self) -> &RunningApp<Actors, Families> {
        self.application
            .as_ref()
            .expect("the issued application runs until its shutdown is joined")
    }

    /// Take the application to shut it down; its cleanup is published afterwards.
    fn into_joining(mut self) -> (RunningApp<Actors, Families>, oneshot::Sender<()>) {
        let application = self
            .application
            .take()
            .expect("the issued application runs until its shutdown is joined");
        let cleaned = self
            .cleaned
            .take()
            .expect("the cleanup publication waits for the joined shutdown");
        (application, cleaned)
    }
}

impl<Actors: Registrations, Families: FamilyDeclarations> Drop for Surrenderable<Actors, Families> {
    fn drop(&mut self) {
        let (Some(application), Some(cleaned)) = (self.application.take(), self.cleaned.take())
        else {
            return;
        };
        let Ok(executor) = Handle::try_current() else {
            return;
        };
        let surrendered = application.surrender();
        drop(executor.spawn(async move {
            surrendered.await;
            let (Ok(()) | Err(())) = cleaned.send(());
        }));
    }
}

/// A started application and the work it has not yet run.
struct Issued<Work, Actors: Registrations, Families: FamilyDeclarations> {
    application: RunningApp<Actors, Families>,
    work: Work,
}

impl<Actor, Exports, BindingFn, BindResult, Actors, Families>
    Node<Actor, Exports, BindingFn, BindResult, Actors, Families>
{
    /// Read this connection owner's runtime identity as metadata text.
    ///
    /// The identity remains the same after connection close. Authentication and
    /// operation permission remain the provider's separate policies.
    #[must_use]
    pub fn runtime_id(&self) -> String {
        self.session.runtime().as_str().to_owned()
    }

    /// Identity preflight result for the attached endpoint product.
    ///
    /// An ordinary legacy startup has no identity result. A refusal is
    /// retained even when a typed endpoint was attached to a legacy Node.
    #[must_use]
    pub const fn identity_startup(&self) -> Option<&Result<(), IdentityStartupError>> {
        self.identity_startup.as_ref()
    }

    /// Read this Node's listener address metadata.
    ///
    /// Values use the host-and-port form accepted by `ConnectionEndpoints::addresses`,
    /// including the actual ports selected for port-zero inputs. Application
    /// execution and grants separately control actor initialization and ingress.
    /// All current listeners are included; a Node that only connects returns an
    /// empty list.
    pub async fn listen_addresses(&self) -> Vec<String> {
        self.session.listen_addresses().await
    }

    /// Start the declared application on the entered runtime, or return the work.
    async fn start_application<Work>(
        &mut self,
        work: Work,
    ) -> Result<Issued<Work, Actors, Families>, NodeExecutionRefusal<Work>>
    where
        Actors: Registrations,
        Families: FamilyDeclarations,
    {
        let Some(application) = self.application.take() else {
            return Err(NodeExecutionRefusal::ExecutionIssued { work });
        };
        if self.session.is_closed() {
            self.application = Some(application);
            return Err(NodeExecutionRefusal::SessionClosed { work });
        }
        if let Err(cause) = Handle::try_current() {
            self.application = Some(application);
            return Err(NodeExecutionRefusal::Host { work, cause });
        }
        #[cfg(feature = "durable")]
        let application = hosted(application, self.identity.as_deref());
        match application.start().await {
            Ok(application) => Ok(Issued { application, work }),
            Err(cause) => Err(NodeExecutionRefusal::Startup { work, cause }),
        }
    }

    /// Close the Node connection independently of application retirement.
    ///
    /// Retain this separate close Result beside the execution's own. Closing
    /// after surrendering an operation does not prove joined retirement.
    ///
    /// # Errors
    /// Returns the SDK's original error or the original close-poll panic payload.
    /// A polling panic does not establish native task joining. This acquires only
    /// polling unwinds, not construction/disposal panics or cancellation. Explicit
    /// close returns its receipt directly; finalization retains its own receipt.
    pub async fn close(&mut self) -> Result<(), NodeCloseError> {
        self.session.close().await
    }

    /// Consume the Node and close its connection with the same receipt as [`Self::close`].
    ///
    /// Take any attached execution receipts through [`Node::into_parts`] before
    /// discarding a finished Node. Dropping this future surrenders the owned Node
    /// and its receipts.
    ///
    /// # Errors
    /// Returns the original native close error or close-poll panic payload.
    pub async fn into_closed(mut self) -> Result<(), NodeCloseError> {
        self.close().await
    }
}

impl<Actors, Families> Node<(), (), (), Never, Actors, Families> {
    /// Attach one closed export product and the asynchronous binding of registered actor `Actor`.
    ///
    /// `Actor` is the export root: its address and lifecycle prove the exports, and the
    /// binding receives its [`NodeHandle`]. `BindingFn` and all target checks precede
    /// declaration startup and supplied work.
    pub fn exports<Actor, Exports, BindingFn, Targets, BindError>(
        self,
        exports: Exports,
        binding: BindingFn,
    ) -> Node<Actor, Exports, BindingFn, Result<Targets, BindError>, Actors, Families>
    where
        Actor: RegisteredActor,
        BindingFn:
            for<'handle> AsyncFnOnce(&'handle NodeHandle<Actor>) -> Result<Targets, BindError>,
    {
        Node {
            application: self.application,
            session: self.session,
            identity: self.identity,
            identity_startup: self.identity_startup,
            exports,
            binding: Some(Binding::Uninvoked(binding)),
            closed: None,
            unwinds: self.unwinds,
            withdrawal_poll_panic: self.withdrawal_poll_panic,
            withdrawal_disposal_panic: self.withdrawal_disposal_panic,
            actor: PhantomData,
        }
    }

    /// Start the application, await caller-local work, then join the application's shutdown.
    ///
    /// Work borrows the running application for typed actor and Entity access and need
    /// not be Send. The Session stays open; close it separately.
    ///
    /// # Errors
    /// Returns the original callable when the declaration was already issued, the
    /// Session is closed, the Tokio host is absent, or the application did not start.
    /// Only the first and last leave no declaration on this Node.
    pub async fn run_with<Work, Output>(
        &mut self,
        work: Work,
    ) -> Result<NodeRun<Work, Output>, NodeExecutionRefusal<Work>>
    where
        Work: AsyncFnOnce(&RunningApp<Actors, Families>) -> Output,
        Actors: Registrations,
        Families: FamilyDeclarations,
    {
        let Issued { application, work } = self.start_application(work).await?;
        let output = work(&application).await;
        Ok(NodeRun {
            work: NodeWork::Completed(output),
            shutdown: application.shutdown_with_report().await,
        })
    }
}

/// Owned parts of an attached [`Node`] after joined execution.
///
/// Debug output omits retained values.
#[must_use]
pub struct NodeParts<Exports, Targets, BindError> {
    /// Original exports or clients owned by the node.
    pub exports: Exports,
    /// Original binding result. [`Node::into_parts`] always returns it as `Some`.
    pub binding: Option<Result<Targets, BindError>>,
    /// Independent close disposition, including interrupted close polling.
    pub close: Result<(), NodeCloseError>,
    /// Original panic payload from polling export startup, the work or export serving.
    pub execution_poll_panic: Option<Box<dyn Any + Send>>,
    /// Original panic payloads from disposing of those execution futures.
    pub execution_disposal_panics: Vec<Box<dyn Any + Send>>,
    /// Original panic payload from polling withdrawal.
    pub withdrawal_poll_panic: Option<Box<dyn Any + Send>>,
    /// Original panic payload from disposing of withdrawal.
    pub withdrawal_disposal_panic: Option<Box<dyn Any + Send>>,
}

impl<Exports, Targets, BindError> fmt::Debug for NodeParts<Exports, Targets, BindError> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("NodeParts").finish_non_exhaustive()
    }
}

impl<Actor, Exports, BindingFn, Targets, BindError, Actors, Families>
    Node<Actor, Exports, BindingFn, Result<Targets, BindError>, Actors, Families>
{
    /// Consume exports, binding, close disposition and original panic causes.
    ///
    /// Each panic payload transfers without replacement. A withdrawal panic
    /// can leave withdrawal or draining incomplete. The close disposition is
    /// independent and distinguishes interrupted polling from a native result.
    /// On success, [`NodeParts::binding`] holds the original `Some(Ok(_))` or
    /// `Some(Err(_))`, even if disposal of the binding future panicked.
    ///
    /// # Errors
    /// Returns the same Node if either its binding result or close result is absent.
    #[expect(
        clippy::result_large_err,
        reason = "refusal returns the same Node with its original native ownership"
    )]
    pub fn into_parts(self) -> Result<NodeParts<Exports, Targets, BindError>, Self> {
        match self {
            Self {
                exports,
                binding: Some(Binding::Invoked(bound @ Some(_))),
                closed: Some(closed),
                unwinds,
                withdrawal_poll_panic,
                withdrawal_disposal_panic,
                ..
            } => Ok(NodeParts {
                exports,
                binding: bound,
                close: closed,
                execution_poll_panic: unwinds.poll,
                execution_disposal_panics: unwinds.disposals,
                withdrawal_poll_panic,
                withdrawal_disposal_panic,
            }),
            original => Err(original),
        }
    }
}

#[allow(
    private_bounds,
    reason = "only the closed export and client products implement the declaration contract"
)]
impl<Actor, Exports, BindingFn, Targets, BindError, Actors, Families>
    Node<Actor, Exports, BindingFn, Result<Targets, BindError>, Actors, Families>
where
    Actor: RegisteredActor,
    Exports: ActorExports<
            ProtocolOf<Actor>,
            <BehaviorOf<Actor> as Behavior>::Event,
            InstalledFamilies,
            Targets,
        >,
{
    async fn retire(&mut self) {
        let mut withdrawal = Box::pin(self.exports.withdraw());
        self.withdrawal_poll_panic = AssertUnwindSafe(withdrawal.as_mut())
            .catch_unwind()
            .await
            .err();
        self.withdrawal_disposal_panic = catch_unwind(AssertUnwindSafe(|| drop(withdrawal))).err();
        self.closed = Some(self.close().await);
    }

    /// Start the application, serve the Node-owned exports beside caller-local work,
    /// then join the application's shutdown, withdraw the exports and close the Session.
    ///
    /// The binding and every export check precede the work. A refused binding or
    /// declaration leaves the work uninvoked in [`NodeWork::NotInvoked`]; the
    /// application is still shut down and joined. Exports keep serving until the
    /// application's shutdown is joined. Work borrows the running application and
    /// need not be Send; a serving Node awaits [`RunningApp::stopped`] as its work.
    ///
    /// # Errors
    /// Returns the original callable when the declaration was already issued, the
    /// Session is closed, the Tokio host is absent, the application did not start,
    /// or `Actor` is registered as a pool or under a supervisor. A closed Session
    /// or absent host leaves the declaration on this Node. Exporting an actor the
    /// application did not register does not compile.
    ///
    /// # Panics
    /// Unwinds from polling or disposing of export startup, the work and export
    /// serving are held in this Node, as are withdrawal's; none of them skips the
    /// application's shutdown. Close polling preserves its original cause in
    /// `NodeCloseError`. Whole-operation cancellation drops the running application
    /// without joining it.
    pub async fn run_with<Work, Output, Index>(
        &mut self,
        work: Work,
    ) -> Result<NodeRun<Work, Output>, NodeExecutionRefusal<Work>>
    where
        Work: AsyncFnOnce(&RunningApp<Actors, Families>) -> Output,
        Actors: HasActor<Actor, Index>,
        Families: FamilyDeclarations,
        BindingFn:
            for<'handle> AsyncFnOnce(&'handle NodeHandle<Actor>) -> Result<Targets, BindError>,
    {
        let Issued { application, work } = self.start_application(work).await?;
        let (cleaned, cleanup) = oneshot::channel();
        let Some(handle) = node_handle::<Actor, Index, _, _>(&application, cleanup.shared()) else {
            return Err(NodeExecutionRefusal::Unregistered {
                work,
                actor: type_name::<Actor>(),
                shutdown: application.shutdown_with_report().await,
            });
        };
        let issued = Surrenderable {
            application: Some(application),
            cleaned: Some(cleaned),
        };
        let started = self
            .unwinds
            .contain(start_exports(
                &mut self.binding,
                &mut self.exports,
                &self.session,
                IdentityStartup {
                    configured: self.identity.as_deref(),
                    outcome: &mut self.identity_startup,
                },
                &handle,
            ))
            .await;
        let run = {
            let mut serving = Serving {
                run: started.and_then(Result::ok).map(Box::pin),
                unwinds: &mut self.unwinds,
            };
            let work = if serving.run.is_some() {
                serving.beside_work(work, issued.running()).await
            } else {
                NodeWork::NotInvoked(work)
            };
            let (application, cleaned) = issued.into_joining();
            let shutdown = serving.beside_shutdown(application).await;
            // Serving ends once it observes the application joined.
            let (Ok(()) | Err(())) = cleaned.send(());
            serving.finished().await;
            NodeRun { work, shutdown }
        };
        self.retire().await;
        Ok(run)
    }
}

#[cfg(test)]
#[path = "../../tests/node_whitebox/handles.rs"]
pub(crate) mod whitebox;

#[cfg(test)]
#[path = "../../tests/node_whitebox/mod.rs"]
mod tests;
