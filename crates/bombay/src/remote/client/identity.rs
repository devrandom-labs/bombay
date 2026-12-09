use super::super::identity::{IdentityPreflight, NodeIdentity, ReplyFrame, denial};
use super::inputs::{ClientInputs, ClientOrigin, Outgoing, ReplyAuthority, ReplyPayload};
use super::{Client, ClientLimits, ClientResponse, ClientRoute, Exports, RemoteRuntimeId, json};
use crate::MailAddr;
use crate::domain::auth::RequestSequence;
use crate::interface::{ApplicationHandle, ExternalActor};
use crate::ports::identity::{
    AuthorizationDenial, AuthorizationPolicy, AuthorizationRefusal, CallerSession, DeploymentId,
    EvidenceClaims, HostedActor, Identity, IdentityPort, IdentityStartupError,
    IdentityVerificationFailure, Operation, PrincipalAid, ProofBinding, ProofPurpose,
    ProtectionInput, ProtocolName, RequestBinding, RequestScope, ScopedActorId, SequenceExhausted,
    TenantId, VerificationContext, VerificationFailure, VerificationInput, VerifiedEvidence,
};
use behavior::{EstablishedRecipient, Protocol, User};
use futures_util::future::Shared;
use std::cell::OnceCell;
use std::error::Error;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;
use zenoh::Session;

/// Trusted settings of an identity-aware Client on an authenticated Node.
pub struct IdentityClientConfig {
    /// The concrete remote query destination.
    ///
    /// Declaration applies the [`key::QueryKey`](crate::remote::key::QueryKey)
    /// rules and refuses with [`ExportError::Declaration`](crate::remote::ExportError)
    /// whose source is a [`key::Error`](crate::remote::key::Error).
    pub key: String,
    /// Native operation and retention counts.
    pub limits: ClientLimits,
    /// Limits over exact outgoing and acquired protected envelopes.
    pub json: json::Limits,
    /// Native query deadline. A deadline leaves remote execution uncertain.
    pub timeout: Duration,
    /// The application's own name for the local return endpoint.
    /// Native preflight checks ownership of the actual endpoints using the
    /// application's allocations. This name is carried as local configuration.
    pub source: ScopedActorId,
    /// The authenticated principal using this Node's current runtime session.
    pub caller: PrincipalAid,
    /// Exact remote actor and host expected to authorize a reply or denial.
    pub target: HostedActor,
    /// Tenant of the selected remote actor and operation.
    pub tenant: TenantId,
    /// Protocol of the selected remote actor and operation.
    pub protocol: ProtocolName,
}

/// Select and encode the request, and decode an authorized reply.
pub trait ClientProtocol<Requests: Protocol<Addr = MailAddr>> {
    /// Native application message constructed from a verified reply.
    type Message;
    /// The codec's original selection or encoding failure.
    type EncodeError: Error + 'static;
    /// The codec's original reply decoding failure.
    type DecodeError: Error + 'static;

    /// Select an operation from the original input. `None` leaves Get and
    /// sender sequence allocation unattempted.
    ///
    /// # Errors
    /// Returns the original codec selection cause.
    fn select(
        &self,
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Option<OutgoingOperation>, Self::EncodeError>;

    /// Encode the selected operation and its complete protected binding.
    /// The binding includes the Node's issued sequence and exact remote target.
    ///
    /// # Errors
    /// Returns the original codec encoding cause; a sequence may already be used.
    fn encode(
        &self,
        request: &User<MailAddr, Requests::Msg>,
        binding: &RequestBinding,
    ) -> Result<Box<[u8]>, Self::EncodeError>;

    /// Decode an authorized Reply. Authenticated denials bypass this operation.
    ///
    /// # Errors
    /// Returns the original codec decoding cause.
    fn decode(
        &self,
        protected: &[u8],
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Self::Message, Self::DecodeError>;
}

/// The operation and grant revision selected by the outgoing codec.
pub struct OutgoingOperation {
    /// Exact named operation and required permission.
    pub operation: Operation,
    /// Issuer of the leaf grant supporting this operation.
    pub grant_issuer: PrincipalAid,
    /// Expected live revision of the leaf grant's issuer.
    pub authority_revision: u64,
}

/// The cause of a Client reply permission refusal.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum IdentityReplyRefusal<Cause> {
    /// The local authority or binding refused the acquired reply.
    Local(AuthorizationRefusal<Cause>),
    /// The bound remote host authenticated a refusal of this attempt.
    Remote(AuthorizationDenial),
    /// The reserved denial frame was refused before proof verification.
    MalformedDenial,
}

/// The cause of a Client request permission refusal.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum IdentityRequestRefusal<Cause> {
    /// Local authority refused the outgoing operation.
    Authorization(AuthorizationRefusal<Cause>),
    /// This principal must move to a fresh authenticated runtime session.
    SequenceExhausted(SequenceExhausted),
}

/// Client inputs retained by the typed consuming handoff.
pub struct IdentityClientInputs<Provider, Policy, Codec> {
    config: IdentityClientConfig,
    codec: Codec,
    identity: Identity<Provider, Policy>,
    session: Option<ClientSession>,
}

struct ClientSession {
    caller: CallerSession,
    deployment: DeploymentId,
    sequence: Arc<Mutex<RequestSequence>>,
}

impl ClientSession {
    fn register(node: &NodeIdentity, caller: &PrincipalAid) -> Self {
        Self {
            caller: CallerSession {
                principal: caller.clone(),
                runtime: node.runtime().clone(),
            },
            deployment: node.deployment().clone(),
            sequence: node.sequence(caller),
        }
    }
}

/// A Client that binds each request and expected reply to a typed Identity.
pub type IdentityClient<Requests, Provider, Policy, Codec> = Client<
    Requests,
    IdentityClientInputs<Provider, Policy, Codec>,
    VerifiedEvidence,
    <Codec as ClientProtocol<Requests>>::Message,
    <Codec as ClientProtocol<Requests>>::EncodeError,
    <Provider as IdentityPort>::Error,
    IdentityVerificationFailure<<Provider as IdentityPort>::Error>,
    <Codec as ClientProtocol<Requests>>::DecodeError,
    IdentityRequestRefusal<<Policy as AuthorizationPolicy>::Error>,
    IdentityReplyRefusal<<Policy as AuthorizationPolicy>::Error>,
>;

impl<Requests, Provider, Policy, Codec> IdentityClient<Requests, Provider, Policy, Codec>
where
    Requests: Protocol<Addr = MailAddr>,
    Requests::Msg: Send,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ClientProtocol<Requests>,
{
    /// Construct a cold identity-aware Client. The Node checks the deployment,
    /// provider and local endpoints before declaring a native querier.
    pub fn with_identity(
        source: ExternalActor<Requests>,
        config: IdentityClientConfig,
        codec: Codec,
        identity: Identity<Provider, Policy>,
    ) -> Self {
        Self::from_inputs(
            source,
            IdentityClientInputs {
                config,
                codec,
                identity,
                session: None,
            },
        )
    }
}

impl<Message, VerificationError, DecodingError, Cause>
    ClientResponse<
        VerifiedEvidence,
        Message,
        VerificationError,
        DecodingError,
        IdentityReplyRefusal<Cause>,
    >
{
    /// Read a host-authenticated refusal of admission for this attempt.
    ///
    /// The acquired original reply and native outcomes remain in custody.
    /// Earlier submissions of the same request may have entered the remote mailbox.
    #[must_use]
    pub fn authorization_denial(&self) -> Option<AuthorizationDenial> {
        match self.permission.borrow().as_ref() {
            Some(IdentityReplyRefusal::Remote(denial)) => Some(*denial),
            Some(IdentityReplyRefusal::Local(_) | IdentityReplyRefusal::MalformedDenial) | None => {
                None
            }
        }
    }
}

fn reply_context(
    request: Option<&RequestBinding>,
    denial: Option<AuthorizationDenial>,
) -> VerificationContext<'_> {
    let request = request.expect("the acquired reply retains its Get binding");
    let purpose = match denial {
        Some(_) => ProofPurpose::Denial,
        None => ProofPurpose::Reply,
    };
    VerificationContext::Expected(ProofBinding { purpose, request })
}

impl<Requests, Provider, Policy, Codec> ClientInputs<Requests>
    for IdentityClientInputs<Provider, Policy, Codec>
where
    Requests: Protocol<Addr = MailAddr>,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ClientProtocol<Requests>,
{
    type Verification = Result<Arc<EvidenceClaims>, VerificationFailure<Provider::Error>>;
    type Receipt = VerifiedEvidence;
    type Message = Codec::Message;
    type EncodeError = Codec::EncodeError;
    type ProtectError = Provider::Error;
    type VerifyError = IdentityVerificationFailure<Provider::Error>;
    type DecodeError = Codec::DecodeError;
    type RequestError = IdentityRequestRefusal<Policy::Error>;
    type ReplyError = IdentityReplyRefusal<Policy::Error>;
    type RequestGuard<'a>
        = Policy::Guard<'a>
    where
        Self: 'a;
    type ReplyGuard<'a>
        = Policy::Guard<'a>
    where
        Self: 'a;

    fn key(&self) -> &str {
        &self.config.key
    }

    fn limits(&self) -> ClientLimits {
        self.config.limits
    }

    fn json_limits(&self) -> json::Limits {
        self.config.json
    }

    fn timeout(&self) -> Duration {
        self.config.timeout
    }

    fn preflight<Root: Protocol<Addr = MailAddr>, Event, Families>(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        source: &ExternalActor<Requests>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<(), ()> {
        let node = identity.authenticated(&self.identity)?;
        if !application.owns_external(source) {
            return identity.refuse(IdentityStartupError::Runtime);
        }
        self.session = Some(ClientSession::register(node, &self.config.caller));
        Ok(())
    }

    fn select(
        &self,
        origin: ClientOrigin<'_, Requests>,
        binding: &OnceCell<Box<RequestBinding>>,
    ) -> Outgoing<Self::EncodeError, Self::RequestError, Self::RequestGuard<'_>> {
        let selected = match self.codec.select(origin.request) {
            Ok(Some(operation)) => operation,
            Ok(None) => {
                return Outgoing::Encoded {
                    result: Ok(None),
                    guard: None,
                };
            }
            Err(cause) => {
                return Outgoing::Encoded {
                    result: Err(cause),
                    guard: None,
                };
            }
        };
        let Some(session) = &self.session else {
            return Outgoing::Refused(IdentityRequestRefusal::Authorization(
                AuthorizationRefusal::Session,
            ));
        };
        let sequence = session
            .sequence
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .issue();
        let sequence = match sequence {
            Ok(sequence) => sequence,
            Err(cause) => {
                return Outgoing::Refused(IdentityRequestRefusal::SequenceExhausted(cause));
            }
        };
        let binding = binding.get_or_init(|| {
            Box::new(RequestBinding {
                caller: session.caller.clone(),
                deployment: session.deployment.clone(),
                scope: RequestScope {
                    tenant: self.config.tenant.clone(),
                    actor: self.config.target.actor.clone(),
                    protocol: self.config.protocol.clone(),
                    operation: selected.operation,
                },
                target: self.config.target.placement.clone(),
                sequence,
                grant_issuer: selected.grant_issuer,
                authority_revision: selected.authority_revision,
            })
        });
        let permission = match self.identity.authorize_outgoing(binding) {
            Ok(permission) => permission,
            Err(cause) => return Outgoing::Refused(IdentityRequestRefusal::Authorization(cause)),
        };
        Outgoing::Encoded {
            result: self.codec.encode(origin.request, binding).map(Some),
            guard: Some(permission),
        }
    }

    fn protect<'wire>(
        &'wire self,
        encoded: &'wire [u8],
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::ProtectError>> + 'wire {
        let request = origin
            .binding
            .expect("encoding requires the retained request binding");
        self.identity.protection(ProtectionInput {
            protected: encoded,
            binding: ProofBinding {
                purpose: ProofPurpose::Request,
                request,
            },
        })
    }

    fn request_permission(
        &self,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<Self::RequestGuard<'_>, Self::RequestError> {
        let binding = origin.binding.ok_or(IdentityRequestRefusal::Authorization(
            AuthorizationRefusal::Binding,
        ))?;
        self.identity
            .authorize_outgoing(binding)
            .map_err(IdentityRequestRefusal::Authorization)
    }

    fn reply_payload(
        &self,
        protected: &[u8],
    ) -> Result<ReplyPayload<Self::ReplyError>, json::Error> {
        denial(protected).map(|frame| match frame {
            ReplyFrame::Message => ReplyPayload::Message,
            ReplyFrame::Denial(denial) => ReplyPayload::Denial(denial),
            ReplyFrame::MalformedDenial => {
                ReplyPayload::Refused(IdentityReplyRefusal::MalformedDenial)
            }
        })
    }

    fn verify<'wire>(
        &'wire self,
        protected: &'wire [u8],
        proof: &'wire [u8],
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Self::Verification> + 'wire {
        self.identity.verification(VerificationInput {
            protected,
            proof,
            context: reply_context(origin.binding, denial),
        })
    }

    fn issue(
        &self,
        observed: Self::Verification,
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<VerifiedEvidence, Self::VerifyError> {
        self.identity
            .record_verification(observed, reply_context(origin.binding, denial))
    }

    fn reply_permission(
        &self,
        receipt: &Self::Receipt,
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<ReplyAuthority<Self::ReplyGuard<'_>, Self::ReplyError>, Self::ReplyError> {
        let request = origin
            .binding
            .ok_or(IdentityReplyRefusal::Local(AuthorizationRefusal::Binding))?;
        if let Some(denial) = denial {
            let host = self
                .identity
                .authorize_received_denial(receipt, request)
                .map_err(IdentityReplyRefusal::Local)?;
            return Ok(ReplyAuthority::Denial {
                host,
                refusal: IdentityReplyRefusal::Remote(denial),
            });
        }
        self.identity
            .authorize(
                receipt,
                ProofBinding {
                    purpose: ProofPurpose::Reply,
                    request,
                },
            )
            .map(ReplyAuthority::Reply)
            .map_err(IdentityReplyRefusal::Local)
    }

    fn decode(
        &self,
        _receipt: &Self::Receipt,
        protected: &[u8],
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Self::Message, Self::DecodeError> {
        self.codec.decode(protected, request)
    }
}

// The typed constructor reports provider and codec bounds at its own entry point.
// Keep unrelated Node endpoint errors focused on the ordinary declaration shapes.
#[diagnostic::do_not_recommend]
impl<Root, Event, Families, Target, Requests, Provider, Policy, Codec>
    Exports<Root, Event, Families, EstablishedRecipient<Target>>
    for IdentityClient<Requests, Provider, Policy, Codec>
where
    Root: Protocol<Addr = MailAddr>,
    Target: Protocol<Addr = MailAddr, Msg = Codec::Message>,
    Requests: Protocol<Addr = MailAddr>,
    Requests::Msg: Send,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ClientProtocol<Requests>,
{
    type Controls = ClientRoute<Target>;

    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        target: &EstablishedRecipient<Target>,
        _addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()> {
        self.preflight_route(application, target, identity)
    }

    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        self.declare_route(session).await
    }

    async fn withdraw(&mut self) {
        self.retire().await;
    }

    async fn serve(
        &mut self,
        route: Self::Controls,
        runtime: RemoteRuntimeId,
        joined: Shared<oneshot::Receiver<()>>,
    ) {
        self.serve_route(route, runtime, joined).await;
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../../tests/remote_client_whitebox/identity.rs"]
mod tests;
