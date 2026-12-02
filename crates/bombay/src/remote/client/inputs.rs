use super::{ClientLimits, IdentityPreflight, json};
use crate::MailAddr;
use crate::interface::{ApplicationHandle, ExternalActor};
use crate::ports::identity::{AuthorizationDenial, RequestBinding};
use behavior::{Protocol, User};
use std::cell::OnceCell;
use std::future::Future;
use std::time::Duration;

pub(super) struct ClientOrigin<'a, Requests: Protocol<Addr = MailAddr>> {
    pub(super) request: &'a User<MailAddr, Requests::Msg>,
    runtime: &'a str,
    target: MailAddr,
    pub(super) binding: Option<&'a RequestBinding>,
}

impl<'a, Requests: Protocol<Addr = MailAddr>> ClientOrigin<'a, Requests> {
    pub(super) fn new(
        request: &'a User<MailAddr, Requests::Msg>,
        runtime: &'a str,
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
    for (
        String,
        ClientLimits,
        json::Limits,
        Duration,
        Encode,
        Protect,
        Verify,
        Decode,
        CurrentRequest,
        CurrentReply,
    )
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
        &self.0
    }

    fn limits(&self) -> ClientLimits {
        self.1
    }

    fn json_limits(&self) -> json::Limits {
        self.2
    }

    fn timeout(&self) -> Duration {
        self.3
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
            result: (self.4)(origin.request, origin.runtime, origin.target),
            guard: Some(permission),
        }
    }

    fn protect<'wire>(
        &'wire self,
        encoded: &'wire [u8],
        origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Box<[u8]>, ProtectionError>> + 'wire {
        (self.5)(encoded, origin.request)
    }

    fn request_permission(
        &self,
        origin: &ClientOrigin<'_, Requests>,
    ) -> Result<RequestGuard, RequestError> {
        (self.8)(origin.request, origin.runtime, origin.target)
    }

    fn verify<'wire>(
        &'wire self,
        protected: &'wire [u8],
        proof: &'wire [u8],
        _denial: Option<AuthorizationDenial>,
        _origin: &ClientOrigin<'wire, Requests>,
    ) -> impl Future<Output = Result<Receipt, VerificationError>> + 'wire {
        (self.6)(protected, proof)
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
        (self.9)(receipt, origin.request, origin.runtime, origin.target).map(ReplyAuthority::Reply)
    }

    fn decode(
        &self,
        receipt: &Receipt,
        protected: &[u8],
        request: &User<MailAddr, Requests::Msg>,
    ) -> Result<Message, DecodingError> {
        (self.7)(receipt, protected, request)
    }
}
