//! One finalized local Application associated with one freshly opened native runtime.

use super::composition::ComposeApplication;
use super::execution::{ApplicationWorkPresence, RootInterpreter};
use super::work::{EntityWorkOutcome, invoke};
use super::{
    Application, ApplicationHandle, ApplicationOutcome, ApplicationScope, EntityStagingRejection,
    RootRetirement, WorkOutcome,
};
use crate::NativeHost;
use crate::address::MailAddr;
use crate::capabilities::children::{
    ChildBindings, ChildBindingsIn, RetireChildTasks, RuntimeChildBindings,
};
use crate::capabilities::interpreters::NativeConstruction;
#[cfg(feature = "durable")]
use crate::entity::HostIdentity;
use crate::entity::InstallEntityFamilies;
use crate::local::settlement::CommitActions;
use crate::ports::identity::{IdentityStartupError, RuntimeSessionId};
pub use crate::remote_adapter::NodeCloseError;
use crate::remote_adapter::identity::{IdentityPreflight, NodeIdentity};
use crate::remote_adapter::{
    Exports as ActorExports, IdentityDeployment, Network, NodeStartupRefusal, TransportSession,
};
use crate::terminal::{ActorRetirement, RetirementSchema, RootOrigin};
use crate::topology::{ApplicationTopology, RootRegistration};
use behavior::{
    Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode,
    ChildOccurrenceProduct, ClassifySettlement, Never, Protocol,
};
use core::fmt;
use core::future::{Future, Ready};
use core::pin::pin;
use futures_util::FutureExt;
use std::any::Any;
use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use tokio::runtime::{Handle, TryCurrentError};

#[cfg(feature = "durable")]
fn entity_host(identity: &NodeIdentity) -> HostIdentity {
    HostIdentity {
        deployment: identity.deployment().clone(),
        holder: crate::domain::placement::Holder {
            node: identity.host().clone(),
            runtime: identity.runtime().clone(),
        },
    }
}

type Panic = Box<dyn Any + Send>;

#[doc(hidden)]
pub trait NodeWork<Work> {
    type Outcome;
}

impl<Root, Spaces, Members, Families, Actor, StagingFailure, Work, WorkFuture> NodeWork<Work>
    for Node<Root, Spaces, Members, Families>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase,
    Members: ComposeApplication<Root, Actor = Actor, StagingFailure = StagingFailure>,
    Actor: BehaviorSettlements<Protocol = Root::Protocol, Ph = Never>,
    Spaces: ApplicationTopology<Root, Members>,
    Families: InstallEntityFamilies<Spaces>,
    Work: FnOnce(
        ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
    ) -> WorkFuture,
    WorkFuture: Future,
{
    type Outcome = ApplicationOutcome<
        EntityWorkOutcome<
            Application<Root, Spaces, Members, Families>,
            Work,
            WorkFuture::Output,
            (),
            Root,
            Spaces,
            Families,
            StagingFailure,
            (Actor, Arc<Spaces>, ApplicationScope),
        >,
        RootRetirement<
            Root,
            ActorRetirement<
                Actor,
                Spaces::Descendants,
                Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            >,
        >,
        Families::Shutdowns,
    >;
}

enum Binding<Call, Receipt> {
    Uninvoked(Call),
    Invoked(Option<Receipt>),
}

struct IdentityStartup<'node> {
    configured: Option<&'node NodeIdentity>,
    outcome: &'node mut Option<Result<(), IdentityStartupError>>,
}

async fn start_exports<
    'exports,
    RootProtocol,
    Event,
    Receptionists,
    Exports,
    BindingFn,
    Targets,
    BindError,
>(
    binding: &mut Option<Binding<BindingFn, Result<Targets, BindError>>>,
    exports: &'exports mut Exports,
    session: &TransportSession,
    identity: IdentityStartup<'_>,
    application: &ApplicationHandle<RootProtocol, Event, Receptionists>,
) -> Result<
    Option<
        impl Future<Output = ()>
        + use<'exports, RootProtocol, Event, Receptionists, Exports, BindingFn, Targets, BindError>,
    >,
    (),
>
where
    RootProtocol: Protocol<Addr = MailAddr>,
    BindingFn: AsyncFnOnce(
        &ApplicationHandle<RootProtocol, Event, Receptionists>,
    ) -> Result<Targets, BindError>,
    Exports: ActorExports<RootProtocol, Event, Receptionists, Targets>,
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
    Ok(Some(exports.serve(controls, session.runtime(), joined)))
}

/// One finalized ordinary Application and its fresh owned native Session.
///
/// Construct topology, children and Entity families on Application before opening. Node issues
/// that declaration once; it adds no actor lifecycle or replacement policy.
/// Borrowed execution waits leave this owner and its Session outside the wait.
/// Dropping an entire operation is surrender, not a joined retirement fact.
pub struct Node<
    Root,
    Spaces,
    Members = (),
    Families = (),
    Exports = (),
    BindingFn = (),
    BindResult = Never,
> {
    application: Option<Application<Root, Spaces, Members, Families>>,
    session: TransportSession,
    identity: Option<Box<NodeIdentity>>,
    identity_startup: Option<Result<(), IdentityStartupError>>,
    exports: Exports,
    binding: Option<Binding<BindingFn, BindResult>>,
    closed: Option<Result<(), NodeCloseError>>,
    poll_panic: Option<Panic>,
    disposal_panic: Option<Panic>,
    withdrawal_poll_panic: Option<Panic>,
    withdrawal_disposal_panic: Option<Panic>,
}

impl<Root, Spaces, Members, Families, Exports, BindingFn, BindResult> fmt::Debug
    for Node<Root, Spaces, Members, Families, Exports, BindingFn, BindResult>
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

/// Execution was not issued; the original callable remains available.
pub enum NodeExecutionRefusal<Work> {
    /// This Node already transferred its one Application declaration.
    ExecutionIssued { work: Work },
    /// The native Session is closed; no Application input transferred.
    SessionClosed { work: Work },
    /// The host is absent; the original Application was restored to this Node.
    Host { work: Work, cause: TryCurrentError },
}

impl<Work> fmt::Display for NodeExecutionRefusal<Work> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExecutionIssued { .. } => {
                formatter.write_str("the Node application declaration was already transferred")
            }
            Self::SessionClosed { .. } => formatter.write_str("the Node session is closed"),
            Self::Host { cause, .. } => write!(
                formatter,
                "the Node execution requires an entered Tokio runtime: {cause}"
            ),
        }
    }
}

impl<Work> Error for NodeExecutionRefusal<Work> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Host { cause, .. } => Some(cause),
            Self::ExecutionIssued { .. } | Self::SessionClosed { .. } => None,
        }
    }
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
        }
    }
}

/// Error opening a Node with an identity deployment, retaining all inputs.
pub struct IdentityNodeOpenError<App> {
    /// The original unopened application declaration.
    pub application: App,
    /// The original native network settings.
    pub network: Network,
    /// The original identity deployment configuration.
    pub deployment: IdentityDeployment,
    /// The observed startup refusal.
    pub cause: NodeStartupRefusal,
}

impl<App> fmt::Display for IdentityNodeOpenError<App> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, formatter)
    }
}

impl<App> Error for IdentityNodeOpenError<App> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<App> fmt::Debug for IdentityNodeOpenError<App> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IdentityNodeOpenError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

/// The original inputs and observed refusal from opening a native Node.
pub struct NodeOpenError<App> {
    pub application: App,
    pub network: Network,
    pub cause: NodeStartupRefusal,
}

impl<App> fmt::Display for NodeOpenError<App> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, formatter)
    }
}

impl<App> fmt::Debug for NodeOpenError<App> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeOpenError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl<App> Error for NodeOpenError<App> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<Root, Spaces, Members, Families> Application<Root, Spaces, Members, Families> {
    /// Open one private network connection for this Application.
    ///
    /// Network inputs explicitly supply each direction, its credentials, deployment
    /// roots and query capacity. Native configuration and fresh identity stay private.
    /// Successful startup transfers this declaration; every refusal returns the
    /// original Application and Network. Cancelling the entire opening surrenders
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
    /// Returns the original Application and Network with the actual mapping, host
    /// or native opening cause. Outer diagnostics omit credentials and native causes.
    #[expect(
        clippy::result_large_err,
        reason = "return the actual Application and Network without boxing originals"
    )]
    pub async fn open_node(
        self,
        network: Network,
    ) -> Result<Node<Root, Spaces, Members, Families>, NodeOpenError<Self>> {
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
    /// bind its local actor to this Application. Replay and sender sequences
    /// belong to the fresh runtime and are shared by composed endpoints.
    ///
    /// Cancellation and open-task panics behave as in [`Self::open_node`].
    ///
    /// # Errors
    /// Returns the original startup inputs and the observed refusal.
    #[expect(
        clippy::result_large_err,
        reason = "retain Application, Network and deployment on startup refusal"
    )]
    pub async fn open_identity_node(
        self,
        network: Network,
        deployment: IdentityDeployment,
    ) -> Result<Node<Root, Spaces, Members, Families>, IdentityNodeOpenError<Self>> {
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
    ) -> Node<Root, Spaces, Members, Families> {
        Node {
            application: Some(self),
            session,
            identity,
            identity_startup: None,
            exports: (),
            binding: None,
            closed: None,
            poll_panic: None,
            disposal_panic: None,
            withdrawal_poll_panic: None,
            withdrawal_disposal_panic: None,
        }
    }
}

impl<Root, Spaces, Members, Families, Exports, BindingFn, BindResult>
    Node<Root, Spaces, Members, Families, Exports, BindingFn, BindResult>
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

    #[expect(
        clippy::type_complexity,
        reason = "return the original declaration and callable together without a wrapper or a self loan"
    )]
    fn take_application<Work>(
        &mut self,
        work: Work,
    ) -> Result<(Application<Root, Spaces, Members, Families>, Work), NodeExecutionRefusal<Work>>
    {
        if self.application.is_none() {
            return Err(NodeExecutionRefusal::ExecutionIssued { work });
        }
        if self.session.is_closed() {
            return Err(NodeExecutionRefusal::SessionClosed { work });
        }
        match self.application.take() {
            Some(application) => Ok((application, work)),
            None => Err(NodeExecutionRefusal::ExecutionIssued { work }),
        }
    }

    /// Close the Node connection independently of Application retirement.
    ///
    /// First acquire the execution's original work/outcome, native root and both
    /// notifications. Retain this separate close Result. Paired execution and
    /// receiving futures retain their Node borrow until their owners leave scope.
    /// Closing after surrendering an operation does not prove joined retirement.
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

#[allow(
    private_bounds,
    reason = "reuse the existing private Application installation proof"
)]
impl<Root, Spaces, Members, Families, Actor, StagingFailure> Node<Root, Spaces, Members, Families>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase,
    Members: ComposeApplication<Root, Actor = Actor, StagingFailure = StagingFailure>,
    Families: InstallEntityFamilies<Spaces> + Send,
    Spaces: RootRegistration<Root::Protocol> + Send + Sync + 'static,
{
    /// Await caller-local work and the complete joined application retirement.
    ///
    /// Work receives the ordinary Application handle for typed actor clients,
    /// lifecycle requests and composition, using the same callback contract as
    /// `Application::run_with`. Work and its result may borrow caller-local values
    /// and need not be Send. This operation is cold until polled. Canceling a borrowed wait
    /// leaves the owned operation available; dropping the whole operation
    /// surrenders it.
    ///
    /// # Errors
    /// Returns the original callable when execution is refused. A missing host
    /// also restores the original declaration for retry on this same Node.
    ///
    /// # Panics
    /// Retains the existing application setup, work and native SDK contracts.
    pub async fn run_with<Work, WorkFuture>(
        &mut self,
        work: Work,
    ) -> Result<
        ApplicationOutcome<
            WorkOutcome<
                Application<Root, Spaces, Members, Families>,
                Work,
                WorkFuture::Output,
                (),
                EntityStagingRejection<Root, Spaces, Families, Work, StagingFailure>,
                (Actor, Arc<Spaces>, ApplicationScope),
            >,
            RootRetirement<
                Root,
                ActorRetirement<
                    Actor,
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                >,
            >,
            Families::Shutdowns,
        >,
        NodeExecutionRefusal<Work>,
    >
    where
        Spaces: ApplicationTopology<Root, Members> + NativeHost,
        Spaces::Runtime: NativeConstruction,
        Actor: BehaviorBase
            + BehaviorSettlements<Protocol = Root::Protocol, Ph = Never>
            + Send
            + 'static,
        Actor::Event: Send + 'static,
        BehaviorMessage<Actor>: Send + 'static,
        Actor::Sends: Send + 'static,
        Actor::Error: Send + 'static,
        Actor::InterpretationCustody: Send + 'static,
        Actor::SourceCustody: Send + 'static,
        <Actor::Birth as BirthMode>::Child: ChildOccurrenceProduct<
                RuntimeChildBindings<
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Members::Origins,
                >,
            > + Send
            + 'static,
        ChildBindings<
            Actor,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: ChildBindingsIn<Actor, Arc<Spaces>>
            + RetireChildTasks<
                Root = <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                Failures = Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            > + Send
            + 'static,
        RootInterpreter<
            Actor,
            Arc<Spaces>,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: CommitActions<
                Actor,
                Retired = (
                    Vec<<Spaces as ApplicationTopology<Root, Members>>::Descendants>,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                ),
            > + Send
            + 'static,
        Actor::Settlements: ClassifySettlement + Send,
        RootOrigin<Root>: Send + 'static,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants:
            RetirementSchema + Send + 'static,
        Vec<<Spaces::Descendants as RetirementSchema>::Failure>: Send + 'static,
        Families::Installed: 'static,
        Work: FnOnce(
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> WorkFuture,
        WorkFuture: Future,
    {
        let (execution, receiving) = self.execute_with(work)?;
        execution.await;
        Ok(receiving.await)
    }

    /// Issue the declared application with ordinary typed actor work.
    ///
    /// Retain both returned operations outside disposable borrowed waits. Receiving
    /// conserves the original Work/outcome, complete native root/descendants and
    /// independently acquired termination and retirement notification results.
    /// Work receives the same Application handle as joined execution and may
    /// retain caller-local borrows and non-Send values.
    ///
    /// # Errors
    /// Returns original Work for closed Session, already-issued declaration or
    /// missing host; only the latter restores the original declaration for retry.
    pub fn execute_with<Work, WorkFuture>(
        &mut self,
        work: Work,
    ) -> Result<
        (
            impl Future<Output = ()>,
            impl Future<Output = <Self as NodeWork<Work>>::Outcome>,
        ),
        NodeExecutionRefusal<Work>,
    >
    where
        Spaces: ApplicationTopology<Root, Members> + NativeHost,
        Spaces::Runtime: NativeConstruction,
        Actor: BehaviorBase
            + BehaviorSettlements<Protocol = Root::Protocol, Ph = Never>
            + Send
            + 'static,
        Actor::Event: Send + 'static,
        BehaviorMessage<Actor>: Send + 'static,
        Actor::Sends: Send + 'static,
        Actor::Error: Send + 'static,
        Actor::InterpretationCustody: Send + 'static,
        Actor::SourceCustody: Send + 'static,
        <Actor::Birth as BirthMode>::Child: ChildOccurrenceProduct<
                RuntimeChildBindings<
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Members::Origins,
                >,
            > + Send
            + 'static,
        ChildBindings<
            Actor,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: ChildBindingsIn<Actor, Arc<Spaces>>
            + RetireChildTasks<
                Root = <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                Failures = Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            > + Send
            + 'static,
        RootInterpreter<
            Actor,
            Arc<Spaces>,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: CommitActions<
                Actor,
                Retired = (
                    Vec<<Spaces as ApplicationTopology<Root, Members>>::Descendants>,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                ),
            > + Send
            + 'static,
        Actor::Settlements: ClassifySettlement + Send,
        RootOrigin<Root>: Send + 'static,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants:
            RetirementSchema + Send + 'static,
        Vec<<Spaces::Descendants as RetirementSchema>::Failure>: Send + 'static,
        Families::Installed: 'static,
        Work: FnOnce(
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> WorkFuture,
        WorkFuture: Future,
    {
        let (application, work) = self.take_application(work)?;
        #[cfg(feature = "durable")]
        let application = application.with_entity_host(self.identity.as_deref().map(entity_host));
        match application.execute_with_entities_invocation(
            ApplicationWorkPresence::Supplied((
                work,
                move |work: Work,
                      application: ApplicationHandle<
                    Root::Protocol,
                    Actor::Event,
                    Families::Receptionists,
                >| { invoke(work, application) },
            )),
            None::<fn(&_) -> Ready<Result<Option<Ready<()>>, ()>>>,
        ) {
            Ok((execution, (receiving, received_families))) => Ok((execution, async move {
                let (work, root_report, root, notifications) = receiving.await;
                let work = work.into_supplied_with_entities();
                let families = received_families.await;
                ApplicationOutcome::from_native(work, root_report, root, notifications, families)
            })),
            Err((application, work, cause)) => {
                self.application = Some(application);
                Err(NodeExecutionRefusal::Host {
                    work: {
                        let (work, _invoke) = work.into_supplied();
                        work
                    },
                    cause,
                })
            }
        }
    }
}

#[allow(
    private_bounds,
    reason = "the exact composed actor supplies binding capability types"
)]
impl<Root, Spaces, Members, Families> Node<Root, Spaces, Members, Families>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase,
    Members: ComposeApplication<Root>,
    Families: InstallEntityFamilies<Spaces> + Send,
{
    /// Attach one closed export product and its actual asynchronous actor binding.
    /// `BindingFn` and all target checks precede declaration startup and supplied Work.
    pub fn exports<Exports, BindingFn, Targets, BindError>(
        self,
        exports: Exports,
        binding: BindingFn,
    ) -> Node<Root, Spaces, Members, Families, Exports, BindingFn, Result<Targets, BindError>>
    where
        BindingFn: for<'application> AsyncFnOnce(
            &'application ApplicationHandle<
                Root::Protocol,
                <Members::Actor as Behavior>::Event,
                Families::Receptionists,
            >,
        ) -> Result<Targets, BindError>,
    {
        Node {
            application: self.application,
            session: self.session,
            identity: self.identity,
            identity_startup: self.identity_startup,
            exports,
            binding: Some(Binding::Uninvoked(binding)),
            closed: None,
            poll_panic: self.poll_panic,
            disposal_panic: self.disposal_panic,
            withdrawal_poll_panic: self.withdrawal_poll_panic,
            withdrawal_disposal_panic: self.withdrawal_disposal_panic,
        }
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
    /// Original panic payload from polling execution.
    pub execution_poll_panic: Option<Box<dyn Any + Send>>,
    /// Original panic payload from disposing of execution.
    pub execution_disposal_panic: Option<Box<dyn Any + Send>>,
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

impl<Root, Spaces, Members, Families, Exports, BindingFn, Targets, BindError>
    Node<Root, Spaces, Members, Families, Exports, BindingFn, Result<Targets, BindError>>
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
                poll_panic,
                disposal_panic,
                withdrawal_poll_panic,
                withdrawal_disposal_panic,
                ..
            } => Ok(NodeParts {
                exports,
                binding: bound,
                close: closed,
                execution_poll_panic: poll_panic,
                execution_disposal_panic: disposal_panic,
                withdrawal_poll_panic,
                withdrawal_disposal_panic,
            }),
            original => Err(original),
        }
    }
}

#[allow(
    private_bounds,
    reason = "reuse the existing private Application and static export proofs"
)]
impl<Root, Spaces, Members, Families, Exports, BindingFn, Targets, BindError, Actor, StagingFailure>
    Node<Root, Spaces, Members, Families, Exports, BindingFn, Result<Targets, BindError>>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase,
    Members: ComposeApplication<Root, Actor = Actor, StagingFailure = StagingFailure>,
    Families: InstallEntityFamilies<Spaces> + Send,
    Spaces: RootRegistration<Root::Protocol> + Send + Sync + 'static,
{
    async fn retire(&mut self)
    where
        Actor: Behavior<Protocol = Root::Protocol, Ph = Never>,
        Exports: ActorExports<Root::Protocol, Actor::Event, Families::Receptionists, Targets>,
    {
        let mut withdrawal = Box::pin(self.exports.withdraw());
        self.withdrawal_poll_panic = AssertUnwindSafe(withdrawal.as_mut())
            .catch_unwind()
            .await
            .err();
        self.withdrawal_disposal_panic = catch_unwind(AssertUnwindSafe(|| drop(withdrawal))).err();
        self.closed = Some(self.close().await);
    }

    /// Run supplied caller-local work beside the Node-owned exports and join cleanup.
    ///
    /// # Errors
    /// Returns the original callable if execution was already issued, the Session
    /// is closed, or the Tokio host is absent. Host refusal restores the Application.
    /// Binding or declaration refusal remains in the joined outcome and receipts.
    ///
    /// # Panics
    /// Retains existing application setup and native construction/disposal contracts.
    /// Execution and withdrawal poll/disposal panic causes remain separately
    /// stored in this Node. Close polling preserves its original cause in
    /// `NodeCloseError`; a close panic does not erase the acquired Application
    /// outcome or certify joined native close. Other native construction/disposal
    /// panics and whole-operation cancellation retain their existing contracts.
    pub async fn run_with<Work, WorkFuture>(
        &mut self,
        work: Work,
    ) -> Result<
        ApplicationOutcome<
            WorkOutcome<
                Application<Root, Spaces, Members, Families>,
                Work,
                WorkFuture::Output,
                (),
                EntityStagingRejection<Root, Spaces, Families, Work, StagingFailure>,
                (Actor, Arc<Spaces>, ApplicationScope),
            >,
            RootRetirement<
                Root,
                ActorRetirement<
                    Actor,
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                >,
            >,
            Families::Shutdowns,
        >,
        NodeExecutionRefusal<Work>,
    >
    where
        Spaces: ApplicationTopology<Root, Members> + NativeHost,
        Spaces::Runtime: NativeConstruction,
        Actor: BehaviorBase
            + BehaviorSettlements<Protocol = Root::Protocol, Ph = Never>
            + Send
            + 'static,
        Actor::Event: Send + 'static,
        BehaviorMessage<Actor>: Send + 'static,
        Actor::Sends: Send + 'static,
        Actor::Error: Send + 'static,
        Actor::InterpretationCustody: Send + 'static,
        Actor::SourceCustody: Send + 'static,
        <Actor::Birth as BirthMode>::Child: ChildOccurrenceProduct<
                RuntimeChildBindings<
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Members::Origins,
                >,
            > + Send
            + 'static,
        ChildBindings<
            Actor,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: ChildBindingsIn<Actor, Arc<Spaces>>
            + RetireChildTasks<
                Root = <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                Failures = Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            > + Send
            + 'static,
        RootInterpreter<
            Actor,
            Arc<Spaces>,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: CommitActions<
                Actor,
                Retired = (
                    Vec<<Spaces as ApplicationTopology<Root, Members>>::Descendants>,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                ),
            > + Send
            + 'static,
        Actor::Settlements: ClassifySettlement + Send,
        RootOrigin<Root>: Send + 'static,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants:
            RetirementSchema + Send + 'static,
        Vec<<Spaces::Descendants as RetirementSchema>::Failure>: Send + 'static,
        Families::Installed: 'static,
        Work: FnOnce(
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> WorkFuture,
        WorkFuture: Future,
        BindingFn: for<'application> AsyncFnOnce(
            &'application ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> Result<Targets, BindError>,
        Exports: ActorExports<Root::Protocol, Actor::Event, Families::Receptionists, Targets>,
    {
        let (application, work) = self.take_application(work)?;
        #[cfg(feature = "durable")]
        let application = application.with_entity_host(self.identity.as_deref().map(entity_host));
        if let Err(cause) = Handle::try_current() {
            self.application = Some(application);
            return Err(NodeExecutionRefusal::Host { work, cause });
        }
        let binding = &mut self.binding;
        let exports = &mut self.exports;
        let session = &self.session;
        let identity = IdentityStartup {
            configured: self.identity.as_deref(),
            outcome: &mut self.identity_startup,
        };
        let startup = async move |application: &ApplicationHandle<_, _, _>| {
            start_exports(binding, exports, session, identity, application).await
        };
        let outcome = match application.execute_with_entities_invocation(
            ApplicationWorkPresence::Supplied((work, invoke)),
            Some(startup),
        ) {
            Ok((execution, (receiving, families))) => {
                let mut execution = Box::pin(execution);
                self.poll_panic = AssertUnwindSafe(execution.as_mut())
                    .catch_unwind()
                    .await
                    .err();
                self.disposal_panic = catch_unwind(AssertUnwindSafe(|| drop(execution))).err();
                let (work, root_report, native, notes) = receiving.await;
                let work = work.into_supplied_with_entities();
                let families = families.await;
                Ok(ApplicationOutcome::from_native(
                    work,
                    root_report,
                    native,
                    notes,
                    families,
                ))
            }
            Err((application, work, cause)) => {
                self.application = Some(application);
                let (work, _invoke) = work.into_supplied();
                Err(NodeExecutionRefusal::Host { work, cause })
            }
        };
        match outcome {
            Ok(outcome) => {
                self.retire().await;
                Ok(outcome)
            }
            Err(cause) => Err(cause),
        }
    }
    /// Run exports with genuine Work absence, then retain native cleanup and close.
    ///
    /// # Errors
    /// Refuses if execution was already issued, the Session is closed, or the Tokio
    /// host is absent. Host refusal restores the Application for another attempt.
    /// Binding or declaration refusal remains in the joined outcome and receipts.
    ///
    /// # Panics
    /// Retains existing application setup and native construction/disposal contracts.
    /// Execution and withdrawal poll/disposal panic causes remain separately
    /// stored in this Node. Close polling preserves its original cause in
    /// `NodeCloseError`; a close panic does not erase the acquired Application
    /// outcome or certify joined native close. Other native construction/disposal
    /// panics and whole-operation cancellation retain their existing contracts.
    pub async fn run(
        &mut self,
    ) -> Result<
        ApplicationOutcome<
            WorkOutcome<
                Application<Root, Spaces, Members, Families>,
                Option<Never>,
                Option<Never>,
                (),
                EntityStagingRejection<Root, Spaces, Families, Option<Never>, StagingFailure>,
                (Actor, Arc<Spaces>, ApplicationScope),
            >,
            RootRetirement<
                Root,
                ActorRetirement<
                    Actor,
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                >,
            >,
            Families::Shutdowns,
        >,
        NodeExecutionRefusal<Option<Never>>,
    >
    where
        Spaces: ApplicationTopology<Root, Members> + NativeHost,
        Spaces::Runtime: NativeConstruction,
        Actor: BehaviorBase
            + BehaviorSettlements<Protocol = Root::Protocol, Ph = Never>
            + Send
            + 'static,
        Actor::Event: Send + 'static,
        BehaviorMessage<Actor>: Send + 'static,
        Actor::Sends: Send + 'static,
        Actor::Error: Send + 'static,
        Actor::InterpretationCustody: Send + 'static,
        Actor::SourceCustody: Send + 'static,
        <Actor::Birth as BirthMode>::Child: ChildOccurrenceProduct<
                RuntimeChildBindings<
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                    Members::Origins,
                >,
            > + Send
            + 'static,
        ChildBindings<
            Actor,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: ChildBindingsIn<Actor, Arc<Spaces>>
            + RetireChildTasks<
                Root = <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                Failures = Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            > + Send
            + 'static,
        RootInterpreter<
            Actor,
            Arc<Spaces>,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Members::Origins,
        >: CommitActions<
                Actor,
                Retired = (
                    Vec<<Spaces as ApplicationTopology<Root, Members>>::Descendants>,
                    Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
                ),
            > + Send
            + 'static,
        Actor::Settlements: ClassifySettlement + Send,
        RootOrigin<Root>: Send + 'static,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants:
            RetirementSchema + Send + 'static,
        Vec<<Spaces::Descendants as RetirementSchema>::Failure>: Send + 'static,
        Families::Installed: 'static,
        BindingFn: for<'application> AsyncFnOnce(
            &'application ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> Result<Targets, BindError>,
        Exports: ActorExports<Root::Protocol, Actor::Event, Families::Receptionists, Targets>,
    {
        let (application, work) = self.take_application(None)?;
        #[cfg(feature = "durable")]
        let application = application.with_entity_host(self.identity.as_deref().map(entity_host));
        if let Err(cause) = Handle::try_current() {
            self.application = Some(application);
            return Err(NodeExecutionRefusal::Host { work, cause });
        }
        let binding = &mut self.binding;
        let exports = &mut self.exports;
        let session = &self.session;
        let identity = IdentityStartup {
            configured: self.identity.as_deref(),
            outcome: &mut self.identity_startup,
        };
        let startup = async move |application: &ApplicationHandle<_, _, _>| {
            start_exports(binding, exports, session, identity, application).await
        };
        let outcome = match application.execute_with_entities_invocation::<Never, fn(
            Never,
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> Ready<Never>, Ready<Never>, (), _, _>(
            ApplicationWorkPresence::Absent(()),
            Some(startup),
        ) {
            Ok((execution, (receiving, families))) => {
                let mut execution = Box::pin(execution);
                self.poll_panic = AssertUnwindSafe(execution.as_mut())
                    .catch_unwind()
                    .await
                    .err();
                self.disposal_panic = catch_unwind(AssertUnwindSafe(|| drop(execution))).err();
                let (work, root_report, native, notes) = receiving.await;
                let work = work.into_absent_with_entities();
                let families = families.await;
                Ok(ApplicationOutcome::from_native(
                    work,
                    root_report,
                    native,
                    notes,
                    families,
                ))
            }
            Err((application, _, cause)) => {
                self.application = Some(application);
                Err(NodeExecutionRefusal::Host { work, cause })
            }
        };
        match outcome {
            Ok(outcome) => {
                self.retire().await;
                Ok(outcome)
            }
            Err(cause) => Err(cause),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/node_whitebox/mod.rs"]
mod tests;
