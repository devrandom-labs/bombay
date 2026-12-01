use super::{ExportError, RequestKey};
use crate::address::MailAddr;
use crate::ports::identity::AuthorizationDenial;
use behavior::Protocol;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::fmt;
use std::rc::Rc;
use tokio::sync::OwnedSemaphorePermit;
use zenoh::query::Query;

type Panic = Box<dyn Any + Send>;

/// Original payload and proof attachment as received by the adapter.
///
/// Debug output omits both buffers.
#[derive(PartialEq, Eq)]
pub struct ReceivedPair {
    /// Payload bytes, with an empty slice when the payload was absent.
    pub protected: Box<[u8]>,
    /// Proof bytes, with an empty slice when the attachment was absent.
    pub proof: Box<[u8]>,
}

impl fmt::Debug for ReceivedPair {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReceivedPair")
            .finish_non_exhaustive()
    }
}

/// Refusals retained independently from the request, reply, and export paths.
pub struct ExportRefusals<RequestError, ReplyError> {
    /// Refusal reported by the request path, if retained.
    pub request: Option<RequestError>,
    /// Refusal reported by the reply path, if retained.
    pub reply: Option<ReplyError>,
    /// Refusal reported by the export adapter, if retained.
    pub export: Option<ExportError>,
}

/// Original panic payloads retained independently from one producer.
pub struct ProducerPanics {
    /// Panic while constructing the producer future, if retained.
    pub factory: Option<Panic>,
    /// Panic while polling the producer future, if retained.
    pub poll: Option<Panic>,
    /// Panic while dropping the producer future, if retained.
    pub disposal: Option<Panic>,
}

/// Panic payloads from the verification and protection producers.
pub struct ExportPanics {
    /// Panic payloads from the request verification producer.
    pub verification: ProducerPanics,
    /// Panic payloads from the reply protection producer.
    pub protection: ProducerPanics,
}

/// Owned values retained for a remote export request.
///
/// Debug output omits retained values.
pub struct RequestParts<
    Target: Protocol<Addr = MailAddr>,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
> {
    /// Assigned request identity, if available.
    pub key: Option<RequestKey<Target>>,
    /// Original payload and proof as received.
    pub received: ReceivedPair,
    /// Verification outcome still held by the request, if any.
    pub verified: Option<Result<Receipt, VerificationError>>,
    /// Decoding outcome still held by the request. A successful input can move into native selection.
    pub decoded: Option<Result<Input, DecodingError>>,
    /// Native operation value still held by the request, if any.
    pub native: Option<Native>,
    /// Reply encoding outcome still held by the request, if any.
    pub encoding: Option<Result<Box<[u8]>, EncodingError>>,
    /// Reply protection outcome still held by the request, if any.
    pub protection: Option<Result<Box<[u8]>, ProtectionError>>,
    /// Recorded publication outcomes in their original order.
    pub publications: Vec<Result<(), Box<dyn Error + Send + Sync>>>,
    /// Refusals retained by each path.
    pub refusals: ExportRefusals<RequestError, ReplyError>,
    /// Panic payloads retained by each producer.
    pub panics: ExportPanics,
}

impl<
    Target: Protocol<Addr = MailAddr>,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
> fmt::Debug
    for RequestParts<
        Target,
        Receipt,
        Input,
        Native,
        VerificationError,
        DecodingError,
        EncodingError,
        ProtectionError,
        RequestError,
        ReplyError,
    >
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RequestParts")
            .finish_non_exhaustive()
    }
}

type RequestExtraction<
    Target,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
> = Result<
    RequestParts<
        Target,
        Receipt,
        Input,
        Native,
        VerificationError,
        DecodingError,
        EncodingError,
        ProtectionError,
        RequestError,
        ReplyError,
    >,
    ExportRequest<
        Target,
        Receipt,
        Input,
        Native,
        VerificationError,
        DecodingError,
        EncodingError,
        ProtectionError,
        RequestError,
        ReplyError,
    >,
>;

pub(super) enum Identity<Target: Protocol<Addr = MailAddr>> {
    Unassigned,
    Canonical(RequestKey<Target>),
    Duplicate(RequestKey<Target>),
}

/// Affine ownership of a request's original inputs and independently acquired facts.
///
/// Private producers may borrow these facts. Consuming extraction refuses while
/// any producer lease survives, returning the same request without reconstruction.
pub struct ExportRequest<
    Target: Protocol<Addr = MailAddr>,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
> {
    #[expect(
        clippy::type_complexity,
        reason = "the private producer lease preserves each concrete request, native result and error type"
    )]
    pub(super) custody: Rc<
        Custody<
            Target,
            Receipt,
            Input,
            Native,
            VerificationError,
            DecodingError,
            EncodingError,
            ProtectionError,
            RequestError,
            ReplyError,
        >,
    >,
}
pub(super) struct Custody<
    Target: Protocol<Addr = MailAddr>,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
> {
    pub identity: RefCell<Identity<Target>>,
    pub original: (Box<[u8]>, Box<[u8]>),
    pub query: RefCell<Option<(Query, OwnedSemaphorePermit)>>,
    pub verified: RefCell<Option<Result<Receipt, VerificationError>>>,
    pub decoded: RefCell<Option<Result<Input, DecodingError>>>,
    pub native: RefCell<Option<Native>>,
    pub denial: Cell<Option<AuthorizationDenial>>,
    pub encoding: RefCell<Option<Result<Box<[u8]>, EncodingError>>>,
    pub protection: RefCell<Option<Result<Box<[u8]>, ProtectionError>>>,
    pub publications: RefCell<Vec<Result<(), Box<dyn Error + Send + Sync>>>>,
    pub request_refusal: RefCell<Option<RequestError>>,
    pub reply_refusal: RefCell<Option<ReplyError>>,
    pub refusal: RefCell<Option<ExportError>>,
    pub verification_factory: RefCell<Option<Panic>>,
    pub verification_poll: RefCell<Option<Panic>>,
    pub verification_disposal: RefCell<Option<Panic>>,
    pub protection_factory: RefCell<Option<Panic>>,
    pub protection_poll: RefCell<Option<Panic>>,
    pub protection_disposal: RefCell<Option<Panic>>,
    // The actual unit return acquired outside the request operation. It says
    // nothing about authentication, admission, publication or native EOF.
    pub completed: RefCell<Option<()>>,
}
impl<
    Target: Protocol<Addr = MailAddr>,
    Receipt,
    Input,
    Native,
    VerificationError,
    DecodingError,
    EncodingError,
    ProtectionError,
    RequestError,
    ReplyError,
>
    ExportRequest<
        Target,
        Receipt,
        Input,
        Native,
        VerificationError,
        DecodingError,
        EncodingError,
        ProtectionError,
        RequestError,
        ReplyError,
    >
{
    pub(super) fn new(
        original: (Box<[u8]>, Box<[u8]>),
        query: (Query, OwnedSemaphorePermit),
    ) -> Self {
        Self {
            custody: Rc::new(Custody {
                identity: RefCell::new(Identity::Unassigned),
                original,
                query: RefCell::new(Some(query)),
                verified: RefCell::new(None),
                decoded: RefCell::new(None),
                native: RefCell::new(None),
                denial: Cell::new(None),
                encoding: RefCell::new(None),
                protection: RefCell::new(None),
                publications: RefCell::new(Vec::new()),
                request_refusal: RefCell::new(None),
                reply_refusal: RefCell::new(None),
                refusal: RefCell::new(None),
                verification_factory: RefCell::new(None),
                verification_poll: RefCell::new(None),
                verification_disposal: RefCell::new(None),
                protection_factory: RefCell::new(None),
                protection_poll: RefCell::new(None),
                protection_disposal: RefCell::new(None),
                completed: RefCell::new(None),
            }),
        }
    }

    /// Transfer complete original request and native operation values unchanged.
    /// An unfinished query is deliberately surrendered, disposing it before its
    /// count permit. Successful extraction itself is no cleanup certificate.
    ///
    /// # Errors
    /// Returns the same request while a private producer still owns a custody lease.
    pub fn try_into_parts(
        self,
    ) -> RequestExtraction<
        Target,
        Receipt,
        Input,
        Native,
        VerificationError,
        DecodingError,
        EncodingError,
        ProtectionError,
        RequestError,
        ReplyError,
    > {
        let custody = match Rc::try_unwrap(self.custody) {
            Ok(custody) => custody,
            Err(custody) => return Err(Self { custody }),
        };
        discard_query(custody.query.into_inner());
        let key = match custody.identity.into_inner() {
            Identity::Unassigned => None,
            Identity::Canonical(key) | Identity::Duplicate(key) => Some(key),
        };
        let (protected, proof) = custody.original;
        Ok(RequestParts {
            key,
            received: ReceivedPair { protected, proof },
            verified: custody.verified.into_inner(),
            decoded: custody.decoded.into_inner(),
            native: custody.native.into_inner(),
            encoding: custody.encoding.into_inner(),
            protection: custody.protection.into_inner(),
            publications: custody.publications.into_inner(),
            refusals: ExportRefusals {
                request: custody.request_refusal.into_inner(),
                reply: custody.reply_refusal.into_inner(),
                export: custody.refusal.into_inner(),
            },
            panics: ExportPanics {
                verification: ProducerPanics {
                    factory: custody.verification_factory.into_inner(),
                    poll: custody.verification_poll.into_inner(),
                    disposal: custody.verification_disposal.into_inner(),
                },
                protection: ProducerPanics {
                    factory: custody.protection_factory.into_inner(),
                    poll: custody.protection_poll.into_inner(),
                    disposal: custody.protection_disposal.into_inner(),
                },
            },
        })
    }
}

pub(super) fn discard_query(original: Option<(Query, OwnedSemaphorePermit)>) {
    if let Some((query, permit)) = original {
        drop(query);
        drop(permit);
    }
}
