//! Cold actor declarations and their bounded original request ownership.
mod declaration;
#[cfg(feature = "durable")]
mod durable;
mod identity;
mod inputs;
mod query;
#[cfg(feature = "durable")]
pub(crate) use durable::BindDurable;
pub(crate) use query::Exports;
mod request;

use super::ingress::Charged;
use super::json;
use crate::address::MailAddr;
use crate::interface::{
    ApplicationClient, ApplicationHandle, ClientTargetError, ExternalActorError,
};
use crate::observe::{self, Observation, Publisher};
use behavior::{EstablishedRecipient, Protocol};
use core::fmt;
use core::marker::PhantomData;
pub use declaration::{
    OperationDeclaration, Reply, ReplyOriginal, Stop, StopOriginal, Submission, SubmissionOriginal,
    SubmissionPermission, reply, stop, submission,
};
#[cfg(feature = "durable")]
pub use durable::{
    DurableEntry, DurableExport, DurableExportMismatch, DurableOutcome, DurableReply, durable_reply,
};
pub use identity::{ExportProtocol, IdentityExport, IdentityExportConfig, IdentityExportInputs};
pub use inputs::CallbackExportInputs;
pub use request::{ExportPanics, ExportRefusals, ExportRequest, ReceivedPair, RequestParts};
use std::cell::{Cell, RefCell};
use std::collections::TryReserveError;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::{Semaphore, mpsc};
use zenoh::query::{Query, Queryable};

/// An export operation was refused without reconstructing its owned inputs.
///
/// Construction returns its original target beside this cause. Retention returns
/// the supplied protected bytes, proof and opaque receipt beside this cause.
/// `Display` and `Debug` omit native cause text; `Error::source` retains
/// that actual original cause.
pub enum ExportError {
    /// The target is not an actor associated with this exact Application.
    UnownedTarget,
    /// Association passed, but the existing native reply endpoint was refused.
    Endpoint { cause: ExternalActorError },
    /// A supplied query count exceeds the native channel/semaphore range.
    QueryCapacity,
    /// Request storage could not be reserved before declaration.
    Storage { cause: TryReserveError },
    /// The declaration was refused, by Bombay's key validation or by the native
    /// transport. A validation refusal's source is a
    /// [`key::Error`](crate::remote::key::Error).
    Declaration { cause: Box<dyn Error + Send + Sync> },
    /// Native declaration withdrawal failed; the actual cause remains owned.
    Withdrawal { cause: Box<dyn Error + Send + Sync> },
    /// A retained logical identity already protects different request bytes.
    Conflict,
    /// This export cannot retain another distinct request.
    RetentionCapacity,
    /// This Node already has a declaration for the same actor mailbox or protected scope.
    DuplicateTarget,
    /// The installed durable Entity refused its configured route.
    #[cfg(feature = "durable")]
    DurableTarget { cause: Box<dyn Error + Send + Sync> },
    /// The started application did not declare the Entity family a durable export binds.
    #[cfg(feature = "durable")]
    UndeclaredDurableFamily,
    /// This target has no supplied exact shutdown capability.
    StopAuthority,
    /// Protected request framing or bounded JSON was refused.
    Json { cause: super::json::Error },
    /// The native callback could not acquire query custody.
    IngressCapacity { cause: tokio::sync::TryAcquireError },
    /// Query disposal discharged an actual full ingress transfer.
    IngressFull,
    /// Query disposal discharged an actual closed ingress transfer.
    IngressClosed,
}

/// Refusal to establish an export reply client, with its original target.
pub struct ExportClientError<Target: Protocol<Addr = MailAddr>> {
    pub target: EstablishedRecipient<Target>,
    pub cause: ExportError,
}

impl<Target> fmt::Display for ExportClientError<Target>
where
    Target: Protocol<Addr = MailAddr>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, formatter)
    }
}

impl<Target> fmt::Debug for ExportClientError<Target>
where
    Target: Protocol<Addr = MailAddr>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExportClientError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl<Target> Error for ExportClientError<Target>
where
    Target: Protocol<Addr = MailAddr>,
{
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<P: Protocol, Event, Families> ApplicationHandle<P, Event, Families> {
    /// Read an actor's address after checking its association with this Application.
    ///
    /// Association survives actor retirement. This returns the address used in
    /// metadata; operation permission remains the provider's separate policy.
    ///
    /// # Errors
    /// Returns [`ExportError::UnownedTarget`] for a foreign actor or an external
    /// reply endpoint, without allocating a new endpoint.
    pub fn actor_address<TargetProtocol>(
        &self,
        target: &EstablishedRecipient<TargetProtocol>,
    ) -> Result<MailAddr, ExportError>
    where
        TargetProtocol: Protocol<Addr = MailAddr>,
    {
        self.owned_actor_address(target)
            .ok_or(ExportError::UnownedTarget)
    }

    /// Construct a reply client only for an actor owned by this Application.
    ///
    /// The exact root and any owned child use the same operation. Foreign actor
    /// recipients and external reply endpoints are refused before allocation.
    /// Known ownership survives target closure; a later send retains its actual
    /// native closure result and original message.
    ///
    /// This checks association only. It does not publish a network endpoint,
    /// establish readiness, authenticate a caller or grant operation permission.
    /// Sending retains the existing awaited or nonwaiting mailbox contract.
    ///
    /// # Errors
    /// Returns the complete original recipient with its association refusal or
    /// the actual error establishing the existing native reply endpoint.
    pub fn export_client<TargetProtocol, Replies>(
        &self,
        target: EstablishedRecipient<TargetProtocol>,
    ) -> Result<
        ApplicationClient<EstablishedRecipient<TargetProtocol>, Replies>,
        ExportClientError<TargetProtocol>,
    >
    where
        TargetProtocol: Protocol<Addr = MailAddr>,
        TargetProtocol::Msg: Send + 'static,
        Replies: Protocol<Addr = MailAddr>,
        Replies::Msg: Send,
    {
        if let Err(cause) = self.actor_address(&target) {
            return Err(ExportClientError { target, cause });
        }
        self.client_to(target)
            .map_err(|ClientTargetError { target, cause }| ExportClientError {
                target,
                cause: ExportError::Endpoint { cause },
            })
    }
}

impl fmt::Display for ExportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnownedTarget => {
                formatter.write_str("target is not an actor owned by this Application")
            }
            Self::Endpoint { cause } => {
                write!(formatter, "export reply endpoint was refused: {cause}")
            }
            Self::QueryCapacity => formatter.write_str("query count exceeds native capacity"),
            Self::Storage { cause } => write!(formatter, "request storage was refused: {cause}"),
            Self::Declaration { .. } => formatter.write_str("network declaration was refused"),
            Self::Withdrawal { .. } => formatter.write_str("network withdrawal was refused"),
            Self::Conflict => formatter.write_str("request identity protects different bytes"),
            Self::RetentionCapacity => formatter.write_str("retained request capacity exhausted"),
            Self::DuplicateTarget => formatter.write_str("the Node already exports this target"),
            #[cfg(feature = "durable")]
            Self::DurableTarget { .. } => {
                formatter.write_str("the installed durable target refused its configured route")
            }
            #[cfg(feature = "durable")]
            Self::UndeclaredDurableFamily => formatter
                .write_str("the application did not declare this export's durable Entity family"),
            Self::StopAuthority => formatter.write_str("exact actor shutdown authority is absent"),
            Self::Json { .. } => formatter.write_str("protected request shape was refused"),
            Self::IngressCapacity { .. } => formatter.write_str("query custody is full"),
            Self::IngressFull => formatter.write_str("query ingress is full"),
            Self::IngressClosed => formatter.write_str("query ingress is closed"),
        }
    }
}

impl fmt::Debug for ExportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("ExportError")
            .field(&format_args!("{self}"))
            .finish()
    }
}

impl Error for ExportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::UnownedTarget
            | Self::QueryCapacity
            | Self::Conflict
            | Self::RetentionCapacity
            | Self::DuplicateTarget
            | Self::StopAuthority
            | Self::IngressFull
            | Self::IngressClosed => None,
            #[cfg(feature = "durable")]
            Self::UndeclaredDurableFamily => None,
            Self::Json { cause } => Some(cause),
            Self::IngressCapacity { cause } => Some(cause),
            Self::Endpoint { cause } => Some(cause),
            Self::Storage { cause } => Some(cause),
            #[cfg(feature = "durable")]
            Self::DurableTarget { cause } => Some(cause.as_ref()),
            Self::Declaration { cause } | Self::Withdrawal { cause } => Some(cause.as_ref()),
        }
    }
}

/// Disposition of completed refusals that issued no request key.
/// Acquired producer and receipt issuance panics and all keyed requests remain
/// retained in either mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalRetention {
    /// Keep original refusal values for later consuming inspection.
    Retain,
    /// Surrender ordinary refusal originals once every producer lease ends.
    /// This recovers their capacity, but does not reclaim keyed requests or
    /// acquired panic evidence. User destructors run inside Node's caught poll.
    Discharge,
}

/// Explicit query/request maxima and ordinary refusal disposition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExportLimits {
    pub queued_queries: NonZeroUsize,
    pub retained_queries: NonZeroUsize,
    pub retained_requests: NonZeroUsize,
    pub diagnostics: NonZeroUsize,
    pub refusals: RefusalRetention,
}
impl ExportLimits {
    /// A small workload with three queued queries, three retained queries,
    /// three retained requests (including keyed requests), and three diagnostic
    /// slots. Ordinary refusal originals are discharged after their leases end.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            queued_queries: const { NonZeroUsize::new(3).expect("standard queued queries is positive") },
            retained_queries: const {
                NonZeroUsize::new(3).expect("standard retained queries is positive")
            },
            retained_requests: const {
                NonZeroUsize::new(3).expect("standard retained requests is positive")
            },
            diagnostics: const { NonZeroUsize::new(3).expect("standard diagnostics is positive") },
            refusals: RefusalRetention::Discharge,
        }
    }
}

impl Default for ExportLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// One runtime-issued request reference for its target protocol and issuing export.
/// Fields and construction stay private; a key carries no reply or lifecycle authority.
/// Keys are observations, not inputs for admission or lookup. Callers cannot
/// construct them, duplicate ownership, change their target protocol, or use
/// one to submit work to another declaration.
///
/// ```compile_fail,E0451
/// # #[cfg(bombay_layer_check)]
/// # extern crate bombay_remote as bombay;
/// fn forge() -> bombay::remote::RequestKey<bombay::behavior::MessageProtocol<bombay::MailAddr, u8>> {
///     bombay::remote::RequestKey {
///         issuer: std::sync::Weak::new(),
///         row: 0,
///         protocol: std::marker::PhantomData,
///     }
/// }
/// ```
///
/// ```compile_fail,E0599
/// # #[cfg(bombay_layer_check)]
/// # extern crate bombay_remote as bombay;
/// fn duplicate(key: bombay::remote::RequestKey<bombay::behavior::MessageProtocol<bombay::MailAddr, u8>>) {
///     let _duplicate = key.clone();
/// }
/// ```
///
/// ```compile_fail,E0308
/// # #[cfg(bombay_layer_check)]
/// # extern crate bombay_remote as bombay;
/// fn retarget(
///     key: bombay::remote::RequestKey<bombay::behavior::MessageProtocol<bombay::MailAddr, u8>>,
/// ) -> bombay::remote::RequestKey<bombay::behavior::MessageProtocol<bombay::MailAddr, u64>> {
///     key
/// }
/// ```
///
/// ```compile_fail,E0599
/// # #[cfg(bombay_layer_check)]
/// # extern crate bombay_remote as bombay;
/// # type CounterProtocol = bombay::behavior::MessageProtocol<bombay::MailAddr, u8>;
/// fn resubmit(
///     key: &bombay::remote::RequestKey<CounterProtocol>,
///     limits: bombay::remote::ExportLimits,
///     json: bombay::remote::json::Limits,
/// ) {
/// #   let mut export = bombay::remote::Export::new(
/// #       bombay::remote::CallbackExportInputs {
/// #           key: "shop/counter".to_owned(),
/// #           limits,
/// #           json_limits: json,
/// #           decode: |_: &[u8]| Ok::<_, ()>(1_u8),
/// #           verify: async |_: &[u8], _: &[u8]| Ok::<_, ()>(()),
/// #           protect: async |_: &[u8], _: &()| Ok::<_, ()>(Box::<[u8]>::from([2_u8])),
/// #           same_request: |left: &(), right: &()| left == right,
/// #           current_request: |_: &(), _: &str, _: bombay::MailAddr| Ok::<_, ()>(()),
/// #           current_reply: |_: &(), _: &str, _: bombay::MailAddr| Ok::<_, ()>(()),
/// #       },
/// #       bombay::remote::submission::<_, CounterProtocol, _, _>(
/// #           |message: u8| Ok::<_, u8>(move || message),
/// #           |_: &(), _: &bombay::remote::Attempt<Result<(), bombay::TrySendError<u8>>>|
/// #               Ok::<_, ()>(Box::<[u8]>::from([1_u8])),
/// #       ),
/// #   );
///     export.attempt(key);
/// }
/// ```
pub struct RequestKey<Target: Protocol<Addr = MailAddr>> {
    issuer: Weak<Semaphore>,
    row: usize,
    protocol: PhantomData<fn() -> Target>,
}

impl<Target: Protocol<Addr = MailAddr>> PartialEq for RequestKey<Target> {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.issuer, &other.issuer) && self.row == other.row
    }
}

impl<Target: Protocol<Addr = MailAddr>> Eq for RequestKey<Target> {}

impl<Target: Protocol<Addr = MailAddr>> fmt::Debug for RequestKey<Target> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("RequestKey").finish_non_exhaustive()
    }
}
/// An actual attempted operation and its complete returned value.
/// Uncertain means entry without an acquired return; it grants no retry.
pub enum Attempt<Outcome> {
    Unattempted,
    Uncertain,
    Returned(Outcome),
}
impl<Outcome> fmt::Debug for Attempt<Outcome> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unattempted => "Unattempted",
            Self::Uncertain => "Uncertain",
            Self::Returned(_) => "Returned(..)",
        })
    }
}

type Withdrawal = Result<(), Arc<ExportError>>;

struct QueryIngress {
    incoming: mpsc::Receiver<Charged<Query>>,
    issuer: Weak<Semaphore>,
}

/// Cold configuration, pure operation declarations and retained request facts.
/// Native transport ownership stays private. Consuming extraction surrenders any
/// unfinished declaration; only Node's joined result establishes cleanup.
pub struct Export<Inputs, Declarations, Entry> {
    inputs: Inputs,
    declarations: Declarations,
    startup: Option<Result<(), ExportError>>,
    withdrawal: Observation<Option<Withdrawal>>,
    withdrawal_publication: Option<Publisher<Option<Withdrawal>>>,
    withdrawal_receipt: Cell<Option<Withdrawal>>,
    withdrawal_authority: Option<Publisher<()>>,
    withdrawal_intent: Observation<()>,
    ingress: Arc<Mutex<Vec<ExportError>>>,
    entries: RefCell<Vec<Option<Entry>>>,
    declaration: Cell<Option<Queryable<()>>>,
    active: Option<QueryIngress>,
}
impl<Inputs, Declarations, Entry> Export<Inputs, Declarations, Entry> {
    fn cold(inputs: Inputs, declarations: Declarations) -> Self {
        let (withdrawal_authority, withdrawal_intent) = observe::pair();
        let (withdrawal_publication, withdrawal) = observe::pair();
        Self {
            inputs,
            declarations,
            startup: None,
            withdrawal,
            withdrawal_publication: Some(withdrawal_publication),
            withdrawal_receipt: Cell::new(None),
            withdrawal_authority: Some(withdrawal_authority),
            withdrawal_intent,
            ingress: Arc::new(Mutex::new(Vec::new())),
            entries: RefCell::new(Vec::new()),
            active: None,
            declaration: Cell::new(None),
        }
    }
    /// Take the unique authority to withdraw this exact export during Node execution.
    ///
    /// A second take returns `None`. Calling the returned operation creates a
    /// cold future; its first poll requests withdrawal. The owner then stops
    /// accepting queries and surrenders pending producers without rolling back
    /// completed actor work. The target actor, sibling exports and shared
    /// connection remain under their existing owners.
    ///
    /// Awaiting yields the actual native withdrawal result, or `None` after a
    /// settled path that acquired no declaration. Native success does not prove
    /// callback quiescence or actor retirement. Failures use
    /// [`ExportError::Withdrawal`], shared with final consuming extraction.
    /// Its original native cause is neither cloned nor rebuilt.
    ///
    /// Keep the started future outside a cancelled borrowed wait to await it
    /// again. Dropping that whole future surrenders its observation without
    /// revoking the request or erasing the owner's retained result. Dropping it
    /// before its first poll sends no request. Dropping the entire Node before
    /// completion leaves the observation pending; it is not joined withdrawal.
    ///
    /// # Panics
    /// Request publication retains Observe's waker contract: notification may
    /// unwind after intent has been recorded. This does not roll back intent.
    /// Completion notification can likewise unwind after retaining the actual
    /// native result; Node's existing panic and cleanup policy still applies.
    pub fn take_withdrawal(
        &mut self,
    ) -> Option<
        impl AsyncFnOnce() -> Option<Result<(), Arc<ExportError>>> + use<Inputs, Declarations, Entry>,
    > {
        let authority = self.withdrawal_authority.take()?;
        let withdrawal = self.withdrawal.clone();
        Some(async move || {
            authority.complete(());
            withdrawal.await
        })
    }

    async fn undeclare(&self) {
        if let Some(queryable) = self.declaration.take() {
            self.retain_withdrawal(queryable.undeclare().await);
        }
    }

    fn retain_withdrawal(&self, receipt: Result<(), Box<dyn Error + Send + Sync>>) {
        self.withdrawal_receipt.set(Some(
            receipt.map_err(|cause| Arc::new(ExportError::Withdrawal { cause })),
        ));
    }

    fn complete_withdrawal(&mut self) {
        if let Some(publication) = self.withdrawal_publication.take() {
            // Observe retains the original before notifying any foreign waker.
            publication.complete(self.withdrawal_receipt.take());
        }
    }

    /// Transfer configuration, declarations and every retained acquired fact.
    /// With refusal discharge, storage order is not query acquisition order.
    /// Withdrawal failures share one [`ExportError::Withdrawal`] with live
    /// observers. [`Error::source`] borrows its actual native cause. Standard
    /// error forwarding is supported; unique native Box extraction is not promised.
    #[expect(
        clippy::type_complexity,
        reason = "consuming extraction transfers the existing configuration, declarations and independent original receipts"
    )]
    pub fn into_parts(
        self,
    ) -> (
        Inputs,
        Declarations,
        Option<Result<(), ExportError>>,
        Option<Result<(), Arc<ExportError>>>,
        Vec<ExportError>,
        Vec<Entry>,
    ) {
        let Self {
            inputs,
            declarations,
            startup,
            withdrawal,
            withdrawal_receipt,
            ingress,
            entries,
            declaration,
            active,
            ..
        } = self;
        drop(declaration.into_inner());
        drop(active);
        let diagnostics = match Arc::try_unwrap(ingress) {
            Ok(ingress) => ingress.into_inner().unwrap_or_else(PoisonError::into_inner),
            Err(ingress) => {
                std::mem::take(&mut *ingress.lock().unwrap_or_else(PoisonError::into_inner))
            }
        };
        (
            inputs,
            declarations,
            startup,
            withdrawal
                .try_get()
                .flatten()
                .or_else(|| withdrawal_receipt.into_inner()),
            diagnostics,
            entries.into_inner().into_iter().flatten().collect(),
        )
    }
}
impl<Inputs, Declarations, Entry> fmt::Debug for Export<Inputs, Declarations, Entry> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Export").finish_non_exhaustive()
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../../tests/remote_export_whitebox/tests.rs"]
mod tests;
