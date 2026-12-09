use super::{ClientLimits, IdentityPreflight, RemoteRuntimeId, json};
use crate::MailAddr;
use crate::interface::{ApplicationHandle, ExternalActor};
use crate::ports::identity::{AuthorizationDenial, RequestBinding};
use behavior::{Protocol, User};
use std::cell::OnceCell;
use std::future::Future;
use std::time::Duration;

/// Owned construction inputs for a callback-based remote client.
#[must_use]
pub struct CallbackClientInputs<Encode, Protect, Verify, Decode, CurrentRequest, CurrentReply> {
    /// The concrete query key.
    ///
    /// Declaration applies the [`key::QueryKey`](crate::remote::key::QueryKey)
    /// rules and refuses with [`ExportError::Declaration`](crate::remote::ExportError)
    /// whose source is a [`key::Error`](crate::remote::key::Error).
    pub key: String,
    pub limits: ClientLimits,
    pub json_limits: json::Limits,
    pub timeout: Duration,
    pub encode: Encode,
    pub protect: Protect,
    pub verify: Verify,
    pub decode: Decode,
    pub current_request: CurrentRequest,
    pub current_reply: CurrentReply,
}

pub(super) struct ClientOrigin<'a, Requests: Protocol<Addr = MailAddr>> {
    pub(super) request: &'a User<MailAddr, Requests::Msg>,
    runtime: &'a RemoteRuntimeId,
    target: MailAddr,
    pub(super) binding: Option<&'a RequestBinding>,
}

impl<'a, Requests: Protocol<Addr = MailAddr>> ClientOrigin<'a, Requests> {
    pub(super) fn new(
        request: &'a User<MailAddr, Requests::Msg>,
        runtime: &'a RemoteRuntimeId,
        target: MailAddr,
        binding: Option<&'a RequestBinding>,
    ) -> Self {
        Self {
            request,
            runtime,
            target,
            binding,
        }
    }
}

pub(super) enum Outgoing<EncodingError, RequestError, Guard> {
    Encoded {
        result: Result<Option<Box<[u8]>>, EncodingError>,
        guard: Option<Guard>,
    },
    Refused(RequestError),
}

pub(super) enum ReplyPayload<Refusal> {
    Message,
    Denial(AuthorizationDenial),
    Refused(Refusal),
}

pub(super) enum ReplyAuthority<Guard, Refusal> {
    Reply(Guard),
    Denial { host: Guard, refusal: Refusal },
}

pub(super) trait ClientInputs<Requests: Protocol<Addr = MailAddr>> {
    type Verification;
    type Receipt;
    type Message;
    type EncodeError;
    type ProtectError;
    type VerifyError;
    type DecodeError;
    type RequestError;
    type ReplyError;
    type RequestGuard<'a>
    where
        Self: 'a;
    type ReplyGuard<'a>
    where
        Self: 'a;

    fn key(&self) -> &str;
    fn limits(&self) -> ClientLimits;
    fn json_limits(&self) -> json::Limits;
    fn timeout(&self) -> Duration;

    fn preflight<Root: Protocol<Addr = MailAddr>, Event, Families>(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        source: &ExternalActor<Requests>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<(), ()>;

    fn select(
        &self,
        origin: ClientOrigin<'_, Requests>,
        binding: &OnceCell<Box<RequestBinding>>,
    ) -> Outgoing<Self::EncodeError, Self::RequestError, Self::RequestGuard<'_>>;

    fn protect<'wire>(
        &'wire self,
        encoded: &'wire [u8],
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::ProtectError>> + 'wire;

    fn request_permission(
        &self,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<Self::RequestGuard<'_>, Self::RequestError>;

    fn reply_payload(
        &self,
        _protected: &[u8],
    ) -> Result<ReplyPayload<Self::ReplyError>, json::Error> {
        Ok(ReplyPayload::Message)
    }

    fn verify<'wire>(
        &'wire self,
        protected: &'wire [u8],
        proof: &'wire [u8],
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Self::Verification> + 'wire;

    fn issue(
        &self,
        observed: Self::Verification,
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<Self::Receipt, Self::VerifyError>;

    fn reply_permission(
        &self,
        receipt: &Self::Receipt,
        denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<ReplyAuthority<Self::ReplyGuard<'_>, Self::ReplyError>, Self::ReplyError>;

    fn decode(
        &self,
        receipt: &Self::Receipt,
        protected: &[u8],
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Self::Message, Self::DecodeError>;
}

impl<
    Requests,
    Receipt,
    Message,
    EncodingError,
    ProtectionError,
    VerificationError,
    DecodingError,
    RequestError,
    ReplyError,
    Encode,
    Protect,
    Verify,
    Decode,
    CurrentRequest,
    CurrentReply,
    RequestGuard,
    ReplyGuard,
> ClientInputs<Requests>
    for CallbackClientInputs<Encode, Protect, Verify, Decode, CurrentRequest, CurrentReply>
where
    Requests: Protocol<Addr = MailAddr>,
    Encode: Fn(
        &User<MailAddr, Requests::Msg>,
        &str,
        MailAddr,
    ) -> Result<Option<Box<[u8]>>, EncodingError>,
    Protect: AsyncFn(&[u8], &User<MailAddr, Requests::Msg>) -> Result<Box<[u8]>, ProtectionError>,
    Verify: AsyncFn(&[u8], &[u8]) -> Result<Receipt, VerificationError>,
    Decode: Fn(&Receipt, &[u8], &User<MailAddr, Requests::Msg>) -> Result<Message, DecodingError>,
    CurrentRequest:
        Fn(&User<MailAddr, Requests::Msg>, &str, MailAddr) -> Result<RequestGuard, RequestError>,
    CurrentReply: Fn(
        &Receipt,
        &User<MailAddr, Requests::Msg>,
        &str,
        MailAddr,
    ) -> Result<ReplyGuard, ReplyError>,
{
    type Verification = Result<Receipt, VerificationError>;
    type Receipt = Receipt;
    type Message = Message;
    type EncodeError = EncodingError;
    type ProtectError = ProtectionError;
    type VerifyError = VerificationError;
    type DecodeError = DecodingError;
    type RequestError = RequestError;
    type ReplyError = ReplyError;
    type RequestGuard<'a>
        = RequestGuard
    where
        Self: 'a;
    type ReplyGuard<'a>
        = ReplyGuard
    where
        Self: 'a;

    fn key(&self) -> &str {
        &self.key
    }

    fn limits(&self) -> ClientLimits {
        self.limits
    }

    fn json_limits(&self) -> json::Limits {
        self.json_limits
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }

    fn preflight<Root: Protocol<Addr = MailAddr>, Event, Families>(
        &mut self,
        _application: &ApplicationHandle<Root, Event, Families>,
        _source: &ExternalActor<Requests>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<(), ()> {
        identity.legacy()
    }

    fn select(
        &self,
        origin: ClientOrigin<'_, Requests>,
        _binding: &OnceCell<Box<RequestBinding>>,
    ) -> Outgoing<EncodingError, RequestError, RequestGuard> {
        let permission = match self.request_permission(&origin) {
            Ok(permission) => permission,
            Err(cause) => return Outgoing::Refused(cause),
        };
        Outgoing::Encoded {
            result: (self.encode)(origin.request, origin.runtime.as_str(), origin.target),
            guard: Some(permission),
        }
    }

    fn protect<'wire>(
        &'wire self,
        encoded: &'wire [u8],
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Box<[u8]>, ProtectionError>> + 'wire {
        (self.protect)(encoded, origin.request)
    }

    fn request_permission(
        &self,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<RequestGuard, RequestError> {
        (self.current_request)(origin.request, origin.runtime.as_str(), origin.target)
    }

    fn verify<'wire>(
        &'wire self,
        protected: &'wire [u8],
        proof: &'wire [u8],
        _denial: Option<AuthorizationDenial>,
        _origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Receipt, VerificationError>> + 'wire {
        (self.verify)(protected, proof)
    }

    fn issue(
        &self,
        observed: Self::Verification,
        _: Option<AuthorizationDenial>,
        _: &ClientOrigin<'_, Requests>,
    ) -> Result<Receipt, VerificationError> {
        observed
    }

    fn reply_permission(
        &self,
        receipt: &Receipt,
        _denial: Option<AuthorizationDenial>,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<ReplyAuthority<ReplyGuard, ReplyError>, ReplyError> {
        (self.current_reply)(
            receipt,
            origin.request,
            origin.runtime.as_str(),
            origin.target,
        )
        .map(ReplyAuthority::Reply)
    }

    fn decode(
        &self,
        receipt: &Receipt,
        protected: &[u8],
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Message, DecodingError> {
        (self.decode)(receipt, protected, request)
    }
}
