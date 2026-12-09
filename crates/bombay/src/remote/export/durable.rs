//! Protected dispatch to the Entity selected when the Node starts.

use std::error::Error;
use std::sync::Arc;

use behavior::{EstablishedRecipient, Never, Protocol};
use behavior_actors::StopOnShutdown;
use core::future::{Future, Pending};
use core::marker::PhantomData;
use core::pin::Pin;
use futures_util::future::{Either, Shared};
use tokio::sync::oneshot;
use zenoh::Session;

use super::super::identity::IdentityPreflight;
use crate::ActorRetirementReport;
use crate::address::MailAddr;
use crate::entity::durable::{
    DurableActor, DurableCall, DurableDescriptor, DurableEntity, DurablePort, DurableProtocol,
    DurableTarget, ReplyOf,
};
use crate::entity::{AdmissionFailure, EntityDefinition, NativeEntityHost};
use crate::interface::{ActorInterface, ApplicationHandle, ExternalActorError};
use crate::local::reply::{AwaitedReply, CallError, correlate};
use crate::ports::identity::{
    AuthorizationPolicy, Identity, IdentityPort, OperationName, VerifiedEvidence,
};
use crate::topology::Hosts;

use super::super::RemoteRuntimeId;
use super::declaration::{
    Bound, Commands, Delivery, IdentityCommands, OperationDeclaration, Reception,
};
use super::query::{BoundExport, Exports, Retirement};
use super::{Export, ExportError, ExportProtocol, IdentityExport, IdentityExportConfig};

/// Labels refused before a durable export can be attached to the Node.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DurableExportMismatch {
    #[error("the configured actor differs from the durable target")]
    Actor,
    #[error("the configured tenant differs from the durable target")]
    Tenant,
    #[error("the configured protocol differs from the durable target")]
    Protocol,
}

/// A descriptor and the application family role through which it must bind.
pub struct DurableRoute<Role, Position, Port: DurablePort> {
    role: Role,
    descriptor: DurableDescriptor<Port>,
    position: PhantomData<fn() -> Position>,
}

impl<Role, Position, Port: DurablePort> DurableRoute<Role, Position, Port> {
    /// Select the family and Entity before the Node starts.
    pub const fn new(role: Role, descriptor: DurableDescriptor<Port>) -> Self {
        Self {
            role,
            descriptor,
            position: PhantomData,
        }
    }

    pub(crate) const fn role(&self) -> &Role {
        &self.role
    }

    pub(crate) const fn descriptor(&self) -> &DurableDescriptor<Port> {
        &self.descriptor
    }
}

/// A protected export that binds its own Entity during Node startup.
pub struct DurableExport<Inner, Route> {
    export: Inner,
    route: Route,
}

type Endpoint<Root, Provider, Policy, Codec, Port, Spaces, Project, Build, Encode, EncodingError> =
    IdentityExport<
        Root,
        Provider,
        Policy,
        Codec,
        OperationDeclaration<DurableReply<Port, Spaces, Project, Build, Encode>>,
        DurableEntry<Port, Build>,
        EncodingError,
    >;

impl<
    Root,
    Provider,
    Policy,
    Codec,
    Port,
    Spaces,
    Project,
    Build,
    Encode,
    EncodingError,
    Role,
    Position,
>
    DurableExport<
        Endpoint<
            Root,
            Provider,
            Policy,
            Codec,
            Port,
            Spaces,
            Project,
            Build,
            Encode,
            EncodingError,
        >,
        DurableRoute<Role, Position, Port>,
    >
where
    Root: Protocol<Addr = MailAddr>,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol,
    Port: DurablePort,
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
    Project: Fn(Codec::Input) -> Result<Build, Codec::Input>,
    Build: FnOnce() -> Port::Request,
    Encode: Fn(&VerifiedEvidence, &DurableOutcome<Port>) -> Result<Box<[u8]>, EncodingError>,
{
    /// Declare an identity export whose operation projects only a durable request.
    ///
    /// Node startup binds the descriptor through its configured family. The Node's
    /// root supplies the proof address and generation. Dispatch uses the bound
    /// Entity and a fresh caller identity from the same application.
    ///
    /// # Errors
    /// Returns the exact configured label that differs from the descriptor.
    pub fn with_durable_target(
        config: IdentityExportConfig,
        route: DurableRoute<Role, Position, Port>,
        declaration: OperationDeclaration<DurableReply<Port, Spaces, Project, Build, Encode>>,
        codec: Codec,
        identity: Identity<Provider, Policy>,
    ) -> Result<Self, DurableExportMismatch> {
        let scope = route.descriptor.scope();
        if config.actor != scope.actor {
            return Err(DurableExportMismatch::Actor);
        }
        if config.tenant != scope.tenant {
            return Err(DurableExportMismatch::Tenant);
        }
        if &config.protocol != route.descriptor.protocol() {
            return Err(DurableExportMismatch::Protocol);
        }
        let mut export = IdentityExport::with_identity(config, declaration, codec, identity);
        export.inputs.require_deployment(scope.deployment.clone());
        Ok(Self { export, route })
    }
}

impl<Inputs, Declarations, Entry, Route> DurableExport<Export<Inputs, Declarations, Entry>, Route> {
    /// Extract the regular export custody after Node execution.
    #[must_use]
    pub fn into_export(self) -> Export<Inputs, Declarations, Entry> {
        self.export
    }

    /// Take the unique withdrawal authority for this export.
    pub fn take_withdrawal(
        &mut self,
    ) -> Option<
        impl AsyncFnOnce() -> Option<Result<(), Arc<ExportError>>>
        + use<Inputs, Declarations, Entry, Route>,
    > {
        self.export.take_withdrawal()
    }
}

pub(crate) trait BindDurable<Families> {
    type Definition: EntityDefinition;
    type Error: Error + Send + Sync + 'static;

    fn bind<Root: Protocol, Event>(
        &self,
        application: &ApplicationHandle<Root, Event, Families>,
    ) -> Result<DurableTarget<Self::Definition>, Self::Error>;
}

impl<Root, Event, Families, Route, Provider, Policy, Codec, Declarations, Native, EncodingError>
    Exports<Root, Event, Families, ()>
    for DurableExport<
        IdentityExport<Root, Provider, Policy, Codec, Declarations, Native, EncodingError>,
        Route,
    >
where
    Root: Protocol<Addr = MailAddr>,
    Route: BindDurable<Families>,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol,
    Declarations: IdentityCommands<Codec::Input, Root, Native = Native, EncodingError = EncodingError>
        + Reception<Native>
        + Delivery<Native, DurableTarget<Route::Definition>>,
{
    type Controls = BoundExport<Root, Event, Root, DurableTarget<Route::Definition>>;

    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        _targets: &(),
        _: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()> {
        let ingress = application.root().established_recipient();
        let address = application.actor_address(&ingress).map_err(|cause| {
            self.export.startup = Some(Err(cause));
        })?;
        self.export.preflight_route(identity, address)?;
        let target = self.route.bind(application).map_err(|cause| {
            self.export.startup = Some(Err(ExportError::DurableTarget {
                cause: Box::new(cause),
            }));
        })?;
        Ok(BoundExport {
            bound: Bound {
                interface: application.interface(ingress),
                control: target,
            },
            application: application.lifecycle(),
        })
    }

    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        self.export.declare_queryable(session).await
    }

    async fn withdraw(&mut self) {
        self.export.withdraw_queryable().await;
    }

    fn serve(
        &mut self,
        controls: Self::Controls,
        runtime: RemoteRuntimeId,
        joined: Shared<oneshot::Receiver<()>>,
    ) -> impl Future<Output = ()> {
        let BoundExport {
            bound: Bound {
                interface,
                control: target,
            },
            application,
        } = controls;
        self.export
            .serving(interface, target, runtime, application, joined)
    }
}

impl<Definition: EntityDefinition> Retirement for DurableTarget<Definition> {
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>> {
        // The stable Entity reference has no individual activation to watch.
        None::<Pending<ActorRetirementReport>>
    }
}

/// Projection and reply encoding for an operation on the export's fixed Entity.
pub struct DurableReply<Port: DurablePort, Spaces, Project, Build, Encode> {
    project: Project,
    encode: Encode,
    target: PhantomData<fn(Build) -> DurableEntity<Port, Spaces>>,
}

/// Create a durable operation. The projection can provide the request only.
pub const fn durable_reply<Port: DurablePort, Spaces, Project, Build, Encode>(
    project: Project,
    encode: Encode,
) -> DurableReply<Port, Spaces, Project, Build, Encode> {
    DurableReply {
        project,
        encode,
        target: PhantomData,
    }
}

impl<Port: DurablePort, Spaces, Project, Build, Encode>
    DurableReply<Port, Spaces, Project, Build, Encode>
{
    /// Name this Entity operation and require its Send permission.
    pub fn with_operation(self, name: OperationName) -> OperationDeclaration<Self> {
        OperationDeclaration::sending(self, name)
    }
}

type Refused<Port> = AdmissionFailure<DurableCall<Port>>;
type PendingDispatch<Port> = Pin<Box<dyn Future<Output = Result<(), Refused<Port>>> + Send>>;

/// Definitive Entity answer or the original native admission or reply refusal.
pub type DurableOutcome<Port> = Result<ReplyOf<Port>, CallError<Refused<Port>>>;

/// Custody of the operation after selection by the authorized export.
pub struct DurableEntry<Port, Build>
where
    Port: DurablePort,
{
    request: Option<Either<Build, Port::Request>>,
    origin: Option<Result<MailAddr, ExternalActorError>>,
    dispatch: Option<PendingDispatch<Port>>,
    reply: Option<AwaitedReply<ReplyOf<Port>>>,
    outcome: Option<DurableOutcome<Port>>,
}

impl<Port, Build> DurableEntry<Port, Build>
where
    Port: DurablePort,
{
    /// Borrow the recorded native outcome, if acquired.
    #[must_use]
    pub const fn outcome(&self) -> Option<&DurableOutcome<Port>> {
        self.outcome.as_ref()
    }

    async fn receive(&mut self) {
        if let Some(dispatch) = self.dispatch.take()
            && let Err(cause) = dispatch.await
        {
            self.outcome = Some(Err(CallError::Refused(cause)));
            self.reply = None;
        }
        if let Some(reply) = self.reply.take() {
            self.outcome = Some(reply.answer().await);
        }
    }
}

impl<Input, Root, Port, Spaces, Project, Build, Encode, EncodingError>
    Commands<Input, VerifiedEvidence, Root> for DurableReply<Port, Spaces, Project, Build, Encode>
where
    Root: Protocol<Addr = MailAddr>,
    Port: DurablePort,
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
    Project: Fn(Input) -> Result<Build, Input>,
    Build: FnOnce() -> Port::Request,
    Encode: Fn(&VerifiedEvidence, &DurableOutcome<Port>) -> Result<Box<[u8]>, EncodingError>,
{
    type Native = DurableEntry<Port, Build>;
    type EncodingError = EncodingError;

    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        (self.project)(input).map(|request| DurableEntry {
            request: Some(Either::Left(request)),
            origin: None,
            dispatch: None,
            reply: None,
            outcome: None,
        })
    }

    fn is_full(&self, _: &Self::Native) -> bool {
        // Native Entity admission owns its queue and exact refusal.
        false
    }

    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Root>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        native.origin = Some(interface.allocate_caller());
        native
            .origin
            .as_ref()
            .map(|origin| origin.as_ref().map(|_| ()))
    }

    fn encode(
        &self,
        receipt: &VerifiedEvidence,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, Self::EncodingError>> {
        native
            .outcome()
            .map(|outcome| (self.encode)(receipt, outcome))
    }
}

impl<Port, Spaces, Project, Build, Encode>
    Delivery<DurableEntry<Port, Build>, DurableTarget<DurableEntity<Port, Spaces>>>
    for DurableReply<Port, Spaces, Project, Build, Encode>
where
    Port: DurablePort,
    Build: FnOnce() -> Port::Request,
    Spaces: Hosts<DurableProtocol<Port>>
        + NativeEntityHost<StopOnShutdown<DurableActor<Port>>, Never>
        + Send
        + Sync
        + 'static,
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut DurableEntry<Port, Build>,
        target: &'native DurableTarget<DurableEntity<Port, Spaces>>,
        _: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        let Some(&Ok(origin)) = native.origin.as_ref() else {
            return Ok(None);
        };
        let Some(input) = native.request.take() else {
            return Ok(None);
        };
        native.request = Some(Either::Right(match input {
            Either::Left(build) => build(),
            Either::Right(request) => request,
        }));
        Ok(Some(move || {
            let Some(Either::Right(request)) = native.request.take() else {
                unreachable!("native entry owns the exact authorized request");
            };
            let (reply, awaiting) = correlate();
            match target.dispatch(origin, DurableCall::new(request, reply)) {
                Ok(dispatch) => {
                    native.reply = Some(awaiting);
                    native.dispatch = Some(Box::pin(dispatch));
                }
                Err(cause) => native.outcome = Some(Err(CallError::Refused(cause))),
            }
        }))
    }

    fn receive<'native>(
        &'native self,
        native: &'native mut DurableEntry<Port, Build>,
        _: &'native DurableTarget<DurableEntity<Port, Spaces>>,
        ending: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        native.dispatch.is_some().then_some(async move {
            tokio::select! {
                biased;
                () = native.receive() => {}
                _ = ending => {}
            }
        })
    }
}

impl<Port, Spaces, Project, Build, Encode> Reception<DurableEntry<Port, Build>>
    for DurableReply<Port, Spaces, Project, Build, Encode>
where
    Port: DurablePort,
    Spaces: Hosts<DurableProtocol<Port>> + Send + Sync + 'static,
{
    fn drain<'native>(
        &'native self,
        native: &'native mut DurableEntry<Port, Build>,
    ) -> Option<impl Future<Output = ()> + 'native> {
        drop(native.dispatch.take());
        drop(native.reply.take());
        None::<core::future::Ready<()>>
    }
}
