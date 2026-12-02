use super::declaration::Commands;
use super::{ExportLimits, RefusalRetention, json};
use crate::address::MailAddr;
use crate::ports::identity::{AuthorizationDenial, ProofPurpose};
use crate::remote::identity::IdentityPreflight;
use behavior::Protocol;
use core::future::Future;

pub(crate) struct ExportEndpoint<'a> {
    pub runtime: &'a str,
    pub address: MailAddr,
}

#[derive(Clone, Copy)]
pub(crate) enum CanonicalTime {
    Construction,
    Admission,
}

pub(crate) enum Selection<Native, Input, Refusal> {
    Selected(Native),
    Unmatched(Input),
    RefusedInput { input: Input, cause: Refusal },
    RefusedOperation { native: Native, cause: Refusal },
}

pub(crate) trait ExportInputs<Target: Protocol<Addr = MailAddr>, Declarations> {
    type Verification;
    type Receipt;
    type Input;
    type Native;
    type VerificationError;
    type DecodingError;
    type EncodingError;
    type ProtectionError;
    type RequestError;
    type ReplyError;
    type RequestGuard<'a>
    where
        Self: 'a;
    type ReplyGuard<'a>
    where
        Self: 'a;

    const CANONICAL: CanonicalTime;

    fn key(&self) -> &str;
    fn limits(&self) -> &ExportLimits;
    fn json_limits(&self) -> &json::Limits;
    fn preflight(
        &mut self,
        identity: &mut IdentityPreflight<'_>,
        address: MailAddr,
    ) -> Result<(), ()>;
    fn verify<'a>(
        &'a self,
        protected: &'a [u8],
        proof: &'a [u8],
    ) -> impl Future<Output = Self::Verification> + 'a;
    fn issue(&self, observed: Self::Verification)
    -> Result<Self::Receipt, Self::VerificationError>;
    fn verification_retention(_: &Self::VerificationError) -> RefusalRetention {
        RefusalRetention::Discharge
    }
    fn decode(&self, protected: &[u8]) -> Result<Self::Input, Self::DecodingError>;
    fn select(
        &self,
        declarations: &Declarations,
        input: Self::Input,
        receipt: &Self::Receipt,
    ) -> Selection<Self::Native, Self::Input, Self::RequestError>;
    fn same_request(&self, original: &Self::Receipt, receipt: &Self::Receipt) -> bool;
    fn authorize_before_decode(
        &self,
        receipt: &Self::Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<Option<Self::RequestGuard<'_>>, Self::RequestError>;
    fn authorize_request(
        &self,
        receipt: &Self::Receipt,
        original: &Self::Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<Self::RequestGuard<'_>, Self::RequestError>;
    fn authorize_reply(
        &self,
        receipt: &Self::Receipt,
        original: &Self::Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<Self::ReplyGuard<'_>, Self::ReplyError>;
    fn protect<'a>(
        &'a self,
        protected: &'a [u8],
        receipt: &'a Self::Receipt,
        purpose: ProofPurpose,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::ProtectionError>> + 'a;

    fn inspect_replay(&self, _: &Self::Receipt) -> Result<(), Self::RequestError> {
        Ok(())
    }

    fn reserve_replay(&self, _: &Self::Receipt) -> Result<(), Self::RequestError> {
        Ok(())
    }

    fn denial(&self, _: &Self::RequestError) -> Option<AuthorizationDenial> {
        None
    }

    fn authorize_denial(
        &self,
        _: &Self::Receipt,
    ) -> Option<Result<Self::ReplyGuard<'_>, Self::ReplyError>> {
        None
    }
}

pub(super) type LegacyInputs<Decode, Verify, Protect, Receipt, CurrentRequest, CurrentReply> = (
    String,
    ExportLimits,
    json::Limits,
    Decode,
    Verify,
    Protect,
    fn(&Receipt, &Receipt) -> bool,
    CurrentRequest,
    CurrentReply,
);

impl<
    Target,
    Receipt,
    Input,
    Native,
    VerificationError,
    EncodingError,
    DecodingError,
    ProtectionError,
    RequestError,
    ReplyError,
    Decode,
    Declarations,
    Verify,
    Protect,
    CurrentRequest,
    CurrentReply,
    RequestGuard,
    ReplyGuard,
> ExportInputs<Target, Declarations>
    for LegacyInputs<Decode, Verify, Protect, Receipt, CurrentRequest, CurrentReply>
where
    Target: Protocol<Addr = MailAddr>,
    Decode: Fn(&[u8]) -> Result<Input, DecodingError>,
    Declarations: Commands<Input, Receipt, Target, Native = Native, EncodingError = EncodingError>,
    Verify: AsyncFn(&[u8], &[u8]) -> Result<Receipt, VerificationError>,
    Protect: AsyncFn(&[u8], &Receipt) -> Result<Box<[u8]>, ProtectionError>,
    CurrentRequest: Fn(&Receipt, &str, MailAddr) -> Result<RequestGuard, RequestError>,
    CurrentReply: Fn(&Receipt, &str, MailAddr) -> Result<ReplyGuard, ReplyError>,
{
    type Verification = Result<Receipt, VerificationError>;
    type Receipt = Receipt;
    type Input = Input;
    type Native = Native;
    type VerificationError = VerificationError;
    type DecodingError = DecodingError;
    type EncodingError = EncodingError;
    type ProtectionError = ProtectionError;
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

    const CANONICAL: CanonicalTime = CanonicalTime::Construction;

    fn key(&self) -> &str {
        &self.0
    }

    fn limits(&self) -> &ExportLimits {
        &self.1
    }

    fn json_limits(&self) -> &json::Limits {
        &self.2
    }

    fn preflight(&mut self, identity: &mut IdentityPreflight<'_>, _: MailAddr) -> Result<(), ()> {
        identity.legacy()
    }

    fn verify<'a>(
        &'a self,
        protected: &'a [u8],
        proof: &'a [u8],
    ) -> impl Future<Output = Result<Receipt, VerificationError>> + 'a {
        (self.4)(protected, proof)
    }

    fn issue(&self, observed: Self::Verification) -> Result<Receipt, VerificationError> {
        observed
    }

    fn decode(&self, protected: &[u8]) -> Result<Input, DecodingError> {
        (self.3)(protected)
    }

    fn select(
        &self,
        declarations: &Declarations,
        input: Input,
        _: &Receipt,
    ) -> Selection<Self::Native, Input, RequestError> {
        match declarations.select(input) {
            Ok(native) => Selection::Selected(native),
            Err(input) => Selection::Unmatched(input),
        }
    }

    fn same_request(&self, original: &Receipt, receipt: &Receipt) -> bool {
        (self.6)(original, receipt)
    }

    fn authorize_before_decode(
        &self,
        receipt: &Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<Option<RequestGuard>, RequestError> {
        (self.7)(receipt, endpoint.runtime, endpoint.address).map(Some)
    }

    fn authorize_request(
        &self,
        receipt: &Receipt,
        _: &Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<RequestGuard, RequestError> {
        (self.7)(receipt, endpoint.runtime, endpoint.address)
    }

    fn authorize_reply(
        &self,
        _: &Receipt,
        original: &Receipt,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<ReplyGuard, ReplyError> {
        (self.8)(original, endpoint.runtime, endpoint.address)
    }

    fn protect<'a>(
        &'a self,
        protected: &'a [u8],
        receipt: &'a Receipt,
        _: ProofPurpose,
    ) -> impl Future<Output = Result<Box<[u8]>, ProtectionError>> + 'a {
        (self.5)(protected, receipt)
    }
}
