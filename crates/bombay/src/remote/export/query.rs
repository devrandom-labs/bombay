use super::declaration::{Commands, Delivery, IdentityCommands, Reception, Target as ActorTarget};
use super::identity::{ExportProtocol, IdentityExport};
use super::inputs::{CanonicalTime, ExportEndpoint, ExportInputs, LegacyInputs, Selection};
use super::request::{Custody, ExportRequest, Identity, ReceivedPair};
use super::{Export, ExportError, ExportLimits, QueryIngress, RefusalRetention, RequestKey};
use crate::address::MailAddr;
use crate::domain::auth::{PayloadMatch, compare_protected_bytes};
use crate::interface::{ActorInterface, ApplicationHandle, ApplicationLifecycle};
use crate::local::endpoint::{ActorRef, ExtractLocalEndpoint};
use crate::observe;
use crate::ports::identity::{
    AuthorizationDenial, AuthorizationPolicy, IdentityPort, ProofPurpose,
};
use crate::remote::identity::{FORBIDDEN, IdentityPreflight};
use crate::remote::ingress::{Charged, try_retain_charged};
use crate::remote::verification::{poll_verification, provide, provide_verification};
use crate::remote::{IngressError, json};
use crate::{ActorRetirementReport, InstalledActor};
use behavior::{EstablishedRecipient, Protocol};
use communication::Capacity;
use core::future::{Future, IntoFuture, poll_fn};
use core::marker::PhantomData;
use core::pin::{Pin, pin};
use futures_util::{
    StreamExt,
    future::{OptionFuture, Shared},
    stream::FuturesUnordered,
};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Semaphore, mpsc, oneshot};
use zenoh::query::Query;
use zenoh::{Session, Wait};

#[cfg(test)]
#[path = "../../../tests/remote_export_whitebox/custody.rs"]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../../tests/remote_export_whitebox/schedule.rs"]
mod schedule;

pub(crate) trait Exports<Root: Protocol<Addr = MailAddr>, Event, Families, Targets> {
    type Controls;
    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        targets: &Targets,
        addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()>;
    async fn declare(&mut self, session: &Session) -> Result<(), ()>;
    async fn withdraw(&mut self);
    fn serve(
        &mut self,
        controls: Self::Controls,
        runtime: String,
        joined: Shared<oneshot::Receiver<()>>,
    ) -> impl Future<Output = ()>;
}

struct ArrivalRoute<'route, Target: Protocol<Addr = MailAddr>, Control> {
    issuer: Weak<Semaphore>,
    interface: &'route ActorInterface<EstablishedRecipient<Target>>,
    control: &'route Control,
    runtime: &'route str,
}

#[allow(
    private_bounds,
    reason = "pure inferred declarations keep their interpreter contracts private"
)]
impl<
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
    Decode,
    Declarations,
    Verify,
    Protect,
    CurrentRequest,
    CurrentReply,
    RequestGuard,
    ReplyGuard,
>
    Export<
        LegacyInputs<Decode, Verify, Protect, Receipt, CurrentRequest, CurrentReply>,
        Declarations,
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
    >
where
    Target: Protocol<Addr = MailAddr>,
    Decode: Fn(&[u8]) -> Result<Input, DecodingError>,
    Declarations: Commands<Input, Receipt, Target, Native = Native, EncodingError = EncodingError>
        + Reception<Native>,
    Verify: AsyncFn(&[u8], &[u8]) -> Result<Receipt, VerificationError>,
    Protect: AsyncFn(&[u8], &Receipt) -> Result<Box<[u8]>, ProtectionError>,
    CurrentRequest: Fn(&Receipt, &str, MailAddr) -> Result<RequestGuard, RequestError>,
    CurrentReply: Fn(&Receipt, &str, MailAddr) -> Result<ReplyGuard, ReplyError>,
{
    /// Construct one cold actor export with explicit limits and typed policies.
    /// Node certifies targets and opens declarations before Work. Provider facts
    /// are retained independently; these callbacks run outside Behavior folds.
    #[expect(
        clippy::too_many_arguments,
        reason = "each limit, declaration and typed policy is an independent explicit export input"
    )]
    pub fn new(
        key: impl Into<String>,
        limits: ExportLimits,
        json: json::Limits,
        decode: Decode,
        declarations: Declarations,
        verify: Verify,
        protect: Protect,
        same_request: fn(&Receipt, &Receipt) -> bool,
        current_request: CurrentRequest,
        current_reply: CurrentReply,
    ) -> Self {
        let (withdrawal_authority, withdrawal_intent) = observe::pair();
        let (withdrawal_publication, withdrawal) = observe::pair();
        Self {
            inputs: (
                key.into(),
                limits,
                json,
                decode,
                verify,
                protect,
                same_request,
                current_request,
                current_reply,
            ),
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
}

type ExportCustody<Target, Inputs, Declarations> = Custody<
    Target,
    <Inputs as ExportInputs<Target, Declarations>>::Receipt,
    <Inputs as ExportInputs<Target, Declarations>>::Input,
    <Inputs as ExportInputs<Target, Declarations>>::Native,
    <Inputs as ExportInputs<Target, Declarations>>::VerificationError,
    <Inputs as ExportInputs<Target, Declarations>>::DecodingError,
    <Inputs as ExportInputs<Target, Declarations>>::EncodingError,
    <Inputs as ExportInputs<Target, Declarations>>::ProtectionError,
    <Inputs as ExportInputs<Target, Declarations>>::RequestError,
    <Inputs as ExportInputs<Target, Declarations>>::ReplyError,
>;

type ExportEntry<Target, Inputs, Declarations> = ExportRequest<
    Target,
    <Inputs as ExportInputs<Target, Declarations>>::Receipt,
    <Inputs as ExportInputs<Target, Declarations>>::Input,
    <Inputs as ExportInputs<Target, Declarations>>::Native,
    <Inputs as ExportInputs<Target, Declarations>>::VerificationError,
    <Inputs as ExportInputs<Target, Declarations>>::DecodingError,
    <Inputs as ExportInputs<Target, Declarations>>::EncodingError,
    <Inputs as ExportInputs<Target, Declarations>>::ProtectionError,
    <Inputs as ExportInputs<Target, Declarations>>::RequestError,
    <Inputs as ExportInputs<Target, Declarations>>::ReplyError,
>;

struct RequestRoute<'a, Target: Protocol<Addr = MailAddr>, Control> {
    interface: &'a ActorInterface<EstablishedRecipient<Target>>,
    control: &'a Control,
    endpoint: ExportEndpoint<'a>,
}

enum Admission {
    Attempted,
    Stopped,
}

#[allow(
    private_bounds,
    reason = "the serving implementation keeps its producer and native interpreter contracts private"
)]
impl<Target, Inputs, Declarations>
    Export<Inputs, Declarations, ExportEntry<Target, Inputs, Declarations>>
where
    Target: Protocol<Addr = MailAddr>,
    Inputs: ExportInputs<Target, Declarations>,
    Declarations: Commands<
            Inputs::Input,
            Inputs::Receipt,
            Target,
            Native = Inputs::Native,
            EncodingError = Inputs::EncodingError,
        > + Reception<Inputs::Native>,
{
    #[expect(
        clippy::too_many_lines,
        clippy::await_holding_refcell_ref,
        reason = "one producer retains exact receipts and encodings; authority loans end before each wait"
    )]
    async fn request<Control>(
        &self,
        row: usize,
        route: ArrivalRoute<'_, Target, Control>,
        ending: impl Future<Output = ActorRetirementReport>,
        joined: Shared<oneshot::Receiver<()>>,
    ) where
        Declarations: Delivery<Inputs::Native, Control>,
        Control: Retirement,
    {
        let ArrivalRoute {
            issuer,
            interface,
            control,
            runtime,
        } = route;
        let custody = Rc::clone(
            &self.entries.borrow()[row]
                .as_ref()
                .expect("an active producer owns its occupied request")
                .custody,
        );
        if let Err(cause) = json::check(
            &custody.original.protected,
            &custody.original.proof,
            self.inputs.json_limits(),
        ) {
            *custody.refusal.borrow_mut() = Some(ExportError::Json { cause });
            return;
        }
        provide_verification(
            || {
                self.inputs
                    .verify(&custody.original.protected, &custody.original.proof)
            },
            |claims| self.inputs.issue(claims),
            &custody.verified,
            &custody.verification_panics,
            joined.clone(),
        )
        .await;
        if !custody.verification_panics.is_empty() {
            return;
        }
        let verified = custody.verified.borrow();
        let Some(Ok(receipt)) = verified.as_ref() else {
            return;
        };
        let target = interface.api().clone().interpret(&mut ExtractLocalEndpoint);
        let route = RequestRoute {
            interface,
            control,
            endpoint: ExportEndpoint {
                runtime,
                address: target.address(),
            },
        };
        let early = match self
            .inputs
            .authorize_before_decode(receipt, &route.endpoint)
        {
            Ok(permission) => permission,
            Err(cause) => {
                *custody.request_refusal.borrow_mut() = Some(cause);
                return;
            }
        };
        if let Some(canonical) = self.retained(receipt) {
            self.route_retained(&custody, receipt, canonical, &route.endpoint, early, joined)
                .await;
            return;
        }
        let Some(native) = self.decode_request(&custody, receipt) else {
            return;
        };
        *custody.native.borrow_mut() = Some(native);
        let key = RequestKey {
            issuer,
            row,
            protocol: PhantomData,
        };
        match self.admit(&custody, receipt, &route, key, early) {
            Ok(Admission::Attempted) => {}
            Ok(Admission::Stopped) => return,
            Err(cause) => {
                self.deny(&custody, receipt, cause, joined).await;
                return;
            }
        }
        let mut ending = pin!(ending);
        match self
            .retry_admission(&custody, receipt, &route, &target, ending.as_mut())
            .await
        {
            Ok(Admission::Attempted) => {}
            Ok(Admission::Stopped) => return,
            Err(cause) => {
                self.deny(&custody, receipt, cause, joined).await;
                return;
            }
        }
        {
            let mut native = custody.native.borrow_mut();
            if let Some(native) = native.as_mut()
                && let Some(receiving) = self.declarations.receive(native, control, ending)
            {
                receiving.await;
            }
        }
        let permission = match self
            .inputs
            .authorize_reply(receipt, receipt, &route.endpoint)
        {
            Ok(permission) => permission,
            Err(cause) => {
                *custody.reply_refusal.borrow_mut() = Some(cause);
                return;
            }
        };
        if let Some(native) = custody.native.borrow().as_ref() {
            *custody.encoding.borrow_mut() = self.declarations.encode(receipt, native);
        }
        drop(permission);
        let encoding = custody.encoding.borrow();
        let Some(Ok(encoded)) = encoding.as_ref() else {
            return;
        };
        self.protect(&custody, receipt, encoded, ProofPurpose::Reply, joined)
            .await;
    }

    async fn route_retained<'authority>(
        &'authority self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
        canonical: RequestKey<Target>,
        endpoint: &ExportEndpoint<'_>,
        early: Option<Inputs::RequestGuard<'authority>>,
        joined: Shared<oneshot::Receiver<()>>,
    ) {
        let original = Rc::clone(
            &self.entries.borrow()[canonical.row]
                .as_ref()
                .expect("issued keys keep their occupied positions")
                .custody,
        );
        if matches!(
            compare_protected_bytes(&original.original.protected, &custody.original.protected),
            PayloadMatch::ConflictingBytes
        ) {
            *custody.refusal.borrow_mut() = Some(ExportError::Conflict);
            return;
        }
        let refusal = if let Some(permission) = early {
            drop(permission);
            None
        } else {
            let verified = original.verified.borrow();
            let Some(Ok(original_receipt)) = verified.as_ref() else {
                return;
            };
            self.inputs
                .authorize_request(receipt, original_receipt, endpoint)
                .err()
        };
        if let Some(cause) = refusal {
            self.deny(custody, receipt, cause, joined).await;
            return;
        }
        // Legacy callers observe their separate reply callback while routing
        // a duplicate, in addition to its fresh publication check.
        if matches!(Inputs::CANONICAL, CanonicalTime::Construction) {
            let verified = original.verified.borrow();
            if let Some(Ok(original_receipt)) = verified.as_ref()
                && let Err(cause) =
                    self.inputs
                        .authorize_reply(original_receipt, original_receipt, endpoint)
            {
                *custody.reply_refusal.borrow_mut() = Some(cause);
                return;
            }
        }
        *custody.identity.borrow_mut() = Identity::Duplicate(canonical);
    }

    fn admit<'authority, Control>(
        &'authority self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
        route: &RequestRoute<'_, Target, Control>,
        key: RequestKey<Target>,
        early: Option<Inputs::RequestGuard<'authority>>,
    ) -> Result<Admission, Inputs::RequestError>
    where
        Declarations: Delivery<Inputs::Native, Control>,
    {
        let permission = match early {
            Some(permission) => permission,
            None => self
                .inputs
                .authorize_request(receipt, receipt, &route.endpoint)?,
        };
        self.inputs.inspect_replay(receipt)?;
        let key = Cell::new(Some(key));
        let publish = || {
            if let Some(key) = key.take() {
                *custody.identity.borrow_mut() = Identity::Canonical(key);
            }
        };
        let mut native = custody.native.borrow_mut();
        let Some(native) = native.as_mut() else {
            return Ok(Admission::Stopped);
        };
        if matches!(
            self.declarations.prepare(native, route.interface),
            Some(Err(_))
        ) {
            return Ok(Admission::Stopped);
        }
        let attempt = match self
            .declarations
            .prepare_attempt(native, route.control, || {
                if matches!(Inputs::CANONICAL, CanonicalTime::Construction) {
                    publish();
                }
            }) {
            Ok(Some(attempt)) => attempt,
            Ok(None) => return Ok(Admission::Stopped),
            Err(cause) => {
                *custody.refusal.borrow_mut() = Some(cause);
                return Ok(Admission::Stopped);
            }
        };
        drop(permission);
        let permission = self
            .inputs
            .authorize_request(receipt, receipt, &route.endpoint)?;
        if matches!(Inputs::CANONICAL, CanonicalTime::Admission) {
            self.inputs.reserve_replay(receipt)?;
            // No caller code runs between reservation and native entry.
            publish();
        }
        attempt();
        drop(permission);
        Ok(Admission::Attempted)
    }

    async fn retry_admission<Control>(
        &self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
        route: &RequestRoute<'_, Target, Control>,
        target: &ActorRef<Target>,
        mut ending: Pin<&mut impl Future<Output = ActorRetirementReport>>,
    ) -> Result<Admission, Inputs::RequestError>
    where
        Declarations: Delivery<Inputs::Native, Control>,
        Control: Retirement,
    {
        let mut retired = pin!(OptionFuture::from(route.control.retirement()));
        while {
            let native = custody.native.borrow();
            let Some(native) = native.as_ref() else {
                return Ok(Admission::Stopped);
            };
            self.declarations.is_full(native)
        } {
            tokio::select! {
                biased;
                Some(_) = &mut retired => return Ok(Admission::Stopped),
                _ = &mut ending => return Ok(Admission::Stopped),
                capacity = target.wait_for_capacity() => match capacity {
                    // Both observations require fresh authority and an actual
                    // nonwaiting call; neither establishes its native result.
                    Capacity::Available | Capacity::Closed => {}
                },
            }
            let mut native = custody.native.borrow_mut();
            let Some(native) = native.as_mut() else {
                return Ok(Admission::Stopped);
            };
            let attempt = match self
                .declarations
                .prepare_attempt(native, route.control, || {})
            {
                Ok(Some(attempt)) => attempt,
                Ok(None) => return Ok(Admission::Stopped),
                Err(cause) => {
                    *custody.refusal.borrow_mut() = Some(cause);
                    return Ok(Admission::Stopped);
                }
            };
            let permission = self
                .inputs
                .authorize_request(receipt, receipt, &route.endpoint)?;
            attempt();
            drop(permission);
        }
        Ok(Admission::Attempted)
    }

    fn retained(&self, receipt: &Inputs::Receipt) -> Option<RequestKey<Target>> {
        self.entries.borrow().iter().flatten().find_map(|request| {
            let identity = request.custody.identity.borrow();
            let Identity::Canonical(key) = &*identity else {
                return None;
            };
            let verified = request.custody.verified.borrow();
            let Some(Ok(original)) = verified.as_ref() else {
                return None;
            };
            self.inputs
                .same_request(original, receipt)
                .then(|| RequestKey {
                    issuer: key.issuer.clone(),
                    row: key.row,
                    protocol: PhantomData,
                })
        })
    }

    async fn protect(
        &self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
        encoded: &[u8],
        purpose: ProofPurpose,
        joined: Shared<oneshot::Receiver<()>>,
    ) {
        provide(
            || self.inputs.protect(encoded, receipt, purpose),
            &custody.protection,
            &custody.protection_panics,
            joined,
        )
        .await;
    }

    async fn deny(
        &self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
        cause: Inputs::RequestError,
        joined: Shared<oneshot::Receiver<()>>,
    ) {
        let denial = self.inputs.denial(&cause);
        *custody.request_refusal.borrow_mut() = Some(cause);
        let Some(AuthorizationDenial::Forbidden) = denial else {
            return;
        };
        {
            match self.inputs.authorize_denial(receipt) {
                Some(Ok(permission)) => {
                    custody.denial.set(denial);
                    drop(permission);
                }
                Some(Err(cause)) => {
                    *custody.reply_refusal.borrow_mut() = Some(cause);
                    return;
                }
                None => return,
            }
        }
        self.protect(custody, receipt, FORBIDDEN, ProofPurpose::Denial, joined)
            .await;
    }

    fn publish(&self, runtime: &str, address: MailAddr) {
        let endpoint = ExportEndpoint { runtime, address };
        for request in self.entries.borrow().iter().flatten() {
            let custody = &request.custody;
            if custody.completed.borrow().is_none() || custody.query.borrow().is_none() {
                continue;
            }
            if let Some(AuthorizationDenial::Forbidden) = custody.denial.get() {
                self.publish_denial(custody);
                drop(custody.query.borrow_mut().take());
                continue;
            }
            let identity = custody.identity.borrow();
            let original = match &*identity {
                Identity::Unassigned => {
                    drop(custody.query.borrow_mut().take());
                    continue;
                }
                Identity::Canonical(_) => Rc::clone(custody),
                Identity::Duplicate(key) => Rc::clone(
                    &self.entries.borrow()[key.row]
                        .as_ref()
                        .expect("issued keys keep their occupied positions")
                        .custody,
                ),
            };
            if original.completed.borrow().is_none() {
                continue;
            }
            let verified = original.verified.borrow();
            let arrival = custody.verified.borrow();
            let encoded = original.encoding.borrow();
            let protected = original.protection.borrow();
            if original.protection_panics.is_empty()
                && let (
                    Some(Ok(original_receipt)),
                    Some(Ok(arrival_receipt)),
                    Some(Ok(encoded)),
                    Some(Ok(proof)),
                ) = (
                    verified.as_ref(),
                    arrival.as_ref(),
                    encoded.as_ref(),
                    protected.as_ref(),
                )
            {
                match self
                    .inputs
                    .authorize_reply(arrival_receipt, original_receipt, &endpoint)
                {
                    Ok(permission) => {
                        self.publish_payload(custody, encoded, proof);
                        drop(permission);
                    }
                    Err(cause) => *custody.reply_refusal.borrow_mut() = Some(cause),
                }
            }
            drop(custody.query.borrow_mut().take());
        }
    }

    fn publish_denial(&self, custody: &ExportCustody<Target, Inputs, Declarations>) {
        let verified = custody.verified.borrow();
        let protected = custody.protection.borrow();
        if !custody.protection_panics.is_empty() {
            return;
        }
        let (Some(Ok(receipt)), Some(Ok(proof))) = (verified.as_ref(), protected.as_ref()) else {
            return;
        };
        if let Err(cause) = json::check(FORBIDDEN, proof, self.inputs.json_limits()) {
            *custody.refusal.borrow_mut() = Some(ExportError::Json { cause });
            return;
        }
        match self.inputs.authorize_denial(receipt) {
            Some(Ok(permission)) => {
                self.publish_payload(custody, FORBIDDEN, proof);
                drop(permission);
            }
            Some(Err(cause)) => *custody.reply_refusal.borrow_mut() = Some(cause),
            None => {}
        }
    }

    fn publish_payload(
        &self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        protected: &[u8],
        proof: &[u8],
    ) {
        if let Some(query) = custody.query.borrow().as_ref() {
            custody.publications.borrow_mut().push(
                query
                    .original
                    .reply(self.inputs.key(), protected.to_vec())
                    .attachment(proof.to_vec())
                    .wait(),
            );
        }
    }

    fn discharge(&self) {
        match self.inputs.limits().refusals {
            RefusalRetention::Retain => return,
            RefusalRetention::Discharge => {}
        }
        let rows = self.entries.borrow().len();
        for row in 0..rows {
            let original = {
                let mut entries = self.entries.borrow_mut();
                let Some(request) = entries[row].as_ref() else {
                    continue;
                };
                let custody = &request.custody;
                if custody.completed.borrow().is_none()
                    || custody.query.borrow().is_some()
                    || !matches!(*custody.identity.borrow(), Identity::Unassigned)
                    || !custody.verification_panics.is_empty()
                    || custody.verified.borrow().as_ref().is_some_and(|result| {
                        matches!(result, Err(refusal) if Inputs::verification_retention(refusal) == RefusalRetention::Retain)
                    })
                    || !custody.protection_panics.is_empty()
                {
                    continue;
                }
                entries[row]
                    .take()
                    .expect("the eligible request remains occupied")
            };
            // Completion is not sole custody. Keep the SAME request and index
            // if any private producer still owns its original facts.
            match original.try_into_parts() {
                Err(original) => self.entries.borrow_mut()[row] = Some(original),
                Ok(parts) => {
                    // No entries/custody loan survives here. The slot is vacant
                    // before user Drop; only serving's caught poll calls this.
                    drop(parts);
                }
            }
        }
    }
    fn decode_request(
        &self,
        custody: &ExportCustody<Target, Inputs, Declarations>,
        receipt: &Inputs::Receipt,
    ) -> Option<Inputs::Native> {
        *custody.decoded.borrow_mut() = Some(self.inputs.decode(&custody.original.protected));
        let decoded = custody.decoded.borrow_mut().take();
        let input = match decoded {
            Some(Ok(input)) => input,
            original => {
                *custody.decoded.borrow_mut() = original;
                return None;
            }
        };
        match self.inputs.select(&self.declarations, input, receipt) {
            Selection::Selected(native) => Some(native),
            Selection::Unmatched(input) => {
                *custody.decoded.borrow_mut() = Some(Ok(input));
                None
            }
            Selection::RefusedInput { input, cause } => {
                *custody.decoded.borrow_mut() = Some(Ok(input));
                *custody.request_refusal.borrow_mut() = Some(cause);
                None
            }
            Selection::RefusedOperation { native, cause } => {
                *custody.native.borrow_mut() = Some(native);
                *custody.request_refusal.borrow_mut() = Some(cause);
                None
            }
        }
    }

    fn retain_query(&self, charged: Charged<Query>) -> Option<usize> {
        let query = &charged.original;
        let vacancy = self.entries.borrow().iter().position(Option::is_none);
        if vacancy.is_none()
            && self.entries.borrow().len() == self.inputs.limits().retained_requests.get()
        {
            drop(charged);
            retain_diagnostic(
                &self.ingress,
                self.inputs.limits().diagnostics.get(),
                ExportError::RetentionCapacity,
            );
            return None;
        }
        let refusal = if query
            .payload()
            .is_some_and(|bytes| bytes.len() > self.inputs.json_limits().input_bytes.get())
        {
            Some(json::Error::InputBytes)
        } else if query
            .attachment()
            .is_some_and(|bytes| bytes.len() > self.inputs.json_limits().proof_bytes.get())
        {
            Some(json::Error::ProofBytes)
        } else {
            None
        };
        if let Some(cause) = refusal {
            drop(charged);
            retain_diagnostic(
                &self.ingress,
                self.inputs.limits().diagnostics.get(),
                ExportError::Json { cause },
            );
            return None;
        }
        let protected = query
            .payload()
            .map(|bytes| bytes.to_bytes().into_owned().into_boxed_slice())
            .unwrap_or_default();
        let proof = query
            .attachment()
            .map(|bytes| bytes.to_bytes().into_owned().into_boxed_slice())
            .unwrap_or_default();
        let original = Some(ExportRequest::new(
            ReceivedPair { protected, proof },
            charged,
        ));
        Some(if let Some(row) = vacancy {
            self.entries.borrow_mut()[row] = original;
            row
        } else {
            let mut entries = self.entries.borrow_mut();
            let row = entries.len();
            entries.push(original);
            row
        })
    }

    async fn serving<Control, Root: Protocol<Addr = MailAddr>, Event>(
        &mut self,
        interface: ActorInterface<EstablishedRecipient<Target>>,
        control: Control,
        runtime: String,
        application: ApplicationLifecycle<Root, Event>,
        mut joined: Shared<oneshot::Receiver<()>>,
    ) where
        Declarations: Delivery<Inputs::Native, Control>,
        Control: Retirement,
    {
        let QueryIngress {
            mut incoming,
            issuer,
        } = self
            .active
            .take()
            .expect("successful declaration retains its native owner");
        let address = interface
            .api()
            .clone()
            .interpret(&mut ExtractLocalEndpoint)
            .address();
        let mut requests = FuturesUnordered::new();
        let mut intent = self.withdrawal_intent.clone().into_future();
        loop {
            tokio::select! {
                biased;
                // Work may still request a cached result after its target retires.
                _ = &mut joined => break,
                () = &mut intent => {
                    requests.clear();
                    break;
                }
                Some(()) = requests.next(), if !requests.is_empty() => {
                    self.publish(&runtime, address);
                    self.discharge();
                }
                original = incoming.recv() => {
                    let Some(query) = original else { break; };
                    let Some(row) = self.retain_query(query) else {
                        continue;
                    };
                    let custody = Rc::clone(&self.entries.borrow()[row].as_ref().expect("new requests occupy their selected position").custody);
                    let route = ArrivalRoute {
                        issuer: issuer.clone(),
                        interface: &interface,
                        control: &control,
                        runtime: &runtime,
                    };
                    let export = &*self;
                    let ending = application.retirement();
                    let joined = joined.clone();
                    requests.push(async move {
                        let mut operation = pin!(export.request(row, route, ending, joined));
                        poll_fn(|cx| poll_verification(operation.as_mut(), &mut custody.completed.borrow_mut(), cx)).await;
                    });
                }
            }
        }
        self.undeclare().await;
        incoming.close();
        while let Ok(original) = incoming.try_recv() {
            drop(original);
        }
        while let Some(()) = requests.next().await {
            self.publish(&runtime, address);
        }
        drop(requests);
        self.complete_withdrawal();
        self.drain().await;
    }
    #[expect(
        clippy::await_holding_refcell_ref,
        reason = "after all producers end, terminal iteration borrows each native owner until its actual replies and EOF are retained"
    )]
    async fn drain(&self) {
        for request in self.entries.borrow().iter().flatten() {
            let custody = Rc::clone(&request.custody);
            drop(custody.query.borrow_mut().take());
            if let Some(native) = custody.native.borrow_mut().as_mut()
                && let Some(draining) = self.declarations.drain(native)
            {
                draining.await;
            }
        }
    }

    fn bind_target<Root, Event, Families, Endpoint>(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        target: &Endpoint,
        addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<BoundExport<Root, Event, Target, Endpoint::Control>, ()>
    where
        Root: Protocol<Addr = MailAddr>,
        Endpoint: ActorTarget<Root, Event, Families, Protocol = Target>,
    {
        let result = target.bind(application).and_then(|controls| {
            let address = application.actor_address(controls.0.api())?;
            if addresses.contains(&address) {
                Err(ExportError::DuplicateTarget)
            } else {
                addresses.push(address);
                Ok((controls, address))
            }
        });
        let ((interface, control), address) = result.map_err(|cause| {
            self.startup = Some(Err(cause));
        })?;
        self.inputs.preflight(identity, address)?;
        Ok((interface, control, application.lifecycle()))
    }
    async fn declare_queryable(&mut self, session: &Session) -> Result<(), ()> {
        let limits = self.inputs.limits();
        let preparation = if limits.queued_queries.get() > Semaphore::MAX_PERMITS
            || limits.retained_queries.get() > Semaphore::MAX_PERMITS
        {
            Err(ExportError::QueryCapacity)
        } else {
            self.entries
                .borrow_mut()
                .try_reserve_exact(limits.retained_requests.get())
                .map_err(|cause| ExportError::Storage { cause })
        };
        if let Err(cause) = preparation {
            self.startup = Some(Err(cause));
            return Err(());
        }
        let (publication, received) = mpsc::channel(limits.queued_queries.get());
        let capacity = Arc::new(Semaphore::new(limits.retained_queries.get()));
        let issuer = Arc::downgrade(&capacity);
        let ingress = Arc::clone(&self.ingress);
        let maximum = limits.diagnostics.get();
        let declaration = session
            .declare_queryable(self.inputs.key())
            .callback(move |query| {
                if let Err(original) = try_retain_charged(&publication, &capacity, query) {
                    let cause = match original {
                        IngressError::Capacity { original, cause } => {
                            drop(original);
                            ExportError::IngressCapacity { cause }
                        }
                        IngressError::Queue { cause } => {
                            let (cause, original) = match cause {
                                TrySendError::Full(original) => {
                                    (ExportError::IngressFull, original)
                                }
                                TrySendError::Closed(original) => {
                                    (ExportError::IngressClosed, original)
                                }
                            };
                            drop(original);
                            cause
                        }
                    };
                    retain_diagnostic(&ingress, maximum, cause);
                }
            })
            .await;
        match declaration {
            Ok(queryable) => {
                self.declaration.set(Some(queryable));
                self.active = Some(QueryIngress {
                    incoming: received,
                    issuer,
                });
                self.startup = Some(Ok(()));
                Ok(())
            }
            Err(cause) => {
                self.startup = Some(Err(ExportError::Declaration { cause }));
                Err(())
            }
        }
    }
    async fn withdraw_queryable(&mut self) {
        self.undeclare().await;
        if let Some(QueryIngress { mut incoming, .. }) = self.active.take() {
            incoming.close();
            while let Ok(original) = incoming.try_recv() {
                drop(original);
            }
        }
        self.complete_withdrawal();
        self.drain().await;
    }
}

fn retain_diagnostic(ingress: &Mutex<Vec<ExportError>>, maximum: usize, cause: ExportError) {
    let mut ingress = ingress.lock().unwrap_or_else(PoisonError::into_inner);
    if ingress.len() < maximum {
        ingress.push(cause);
    }
}

pub(super) trait Retirement {
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>>;
}
impl<B: behavior::Behavior<Protocol: Protocol<Addr = MailAddr>>> Retirement for InstalledActor<B> {
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>> {
        Some(self.retirement())
    }
}
impl<P: Protocol<Addr = MailAddr>, Event> Retirement for Option<ApplicationLifecycle<P, Event>> {
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>> {
        self.as_ref().map(ApplicationLifecycle::retirement)
    }
}

type BoundExport<Root, Event, Target, Control> = (
    ActorInterface<EstablishedRecipient<Target>>,
    Control,
    ApplicationLifecycle<Root, Event>,
);

impl<
    Root,
    Event,
    Families,
    Endpoint,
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
    Decode,
    Declarations,
    Verify,
    Protect,
    CurrentRequest,
    CurrentReply,
    RequestGuard,
    ReplyGuard,
> Exports<Root, Event, Families, Endpoint>
    for Export<
        (
            String,
            ExportLimits,
            json::Limits,
            Decode,
            Verify,
            Protect,
            fn(&Receipt, &Receipt) -> bool,
            CurrentRequest,
            CurrentReply,
        ),
        Declarations,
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
    >
where
    Root: Protocol<Addr = MailAddr>,
    Target: Protocol<Addr = MailAddr>,
    Endpoint: ActorTarget<Root, Event, Families, Protocol = Target>,
    Endpoint::Control: Retirement,
    Decode: Fn(&[u8]) -> Result<Input, DecodingError>,
    Declarations: Commands<Input, Receipt, Target, Native = Native, EncodingError = EncodingError>
        + Reception<Native>
        + Delivery<Native, Endpoint::Control>,
    Verify: AsyncFn(&[u8], &[u8]) -> Result<Receipt, VerificationError>,
    Protect: AsyncFn(&[u8], &Receipt) -> Result<Box<[u8]>, ProtectionError>,
    CurrentRequest: Fn(&Receipt, &str, MailAddr) -> Result<RequestGuard, RequestError>,
    CurrentReply: Fn(&Receipt, &str, MailAddr) -> Result<ReplyGuard, ReplyError>,
{
    type Controls = BoundExport<Root, Event, Target, Endpoint::Control>;
    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        target: &Endpoint,
        addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()> {
        self.bind_target(application, target, addresses, identity)
    }

    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        self.declare_queryable(session).await
    }

    async fn withdraw(&mut self) {
        self.withdraw_queryable().await;
    }

    fn serve(
        &mut self,
        controls: Self::Controls,
        runtime: String,
        joined: Shared<oneshot::Receiver<()>>,
    ) -> impl Future<Output = ()> {
        let (interface, control, application) = controls;
        self.serving(interface, control, runtime, application, joined)
    }
}

// Diagnostics for a missing legacy declaration should point to its
// callback contract.
#[diagnostic::do_not_recommend]
impl<
    Root,
    Event,
    Families,
    Endpoint,
    Target,
    Provider,
    Policy,
    Codec,
    Declarations,
    Native,
    EncodingError,
> Exports<Root, Event, Families, Endpoint>
    for IdentityExport<Target, Provider, Policy, Codec, Declarations, Native, EncodingError>
where
    Root: Protocol<Addr = MailAddr>,
    Target: Protocol<Addr = MailAddr>,
    Endpoint: ActorTarget<Root, Event, Families, Protocol = Target>,
    Endpoint::Control: Retirement,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol,
    Declarations: IdentityCommands<Codec::Input, Target, Native = Native, EncodingError = EncodingError>
        + Reception<Native>
        + Delivery<Native, Endpoint::Control>,
{
    type Controls = BoundExport<Root, Event, Target, Endpoint::Control>;
    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        target: &Endpoint,
        addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()> {
        self.bind_target(application, target, addresses, identity)
    }

    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        self.declare_queryable(session).await
    }

    async fn withdraw(&mut self) {
        self.withdraw_queryable().await;
    }

    fn serve(
        &mut self,
        controls: Self::Controls,
        runtime: String,
        joined: Shared<oneshot::Receiver<()>>,
    ) -> impl Future<Output = ()> {
        let (interface, control, application) = controls;
        self.serving(interface, control, runtime, application, joined)
    }
}

impl<Root: Protocol<Addr = MailAddr>, Event, Families, LeftTargets, RightTargets, Left, Right>
    Exports<Root, Event, Families, (LeftTargets, RightTargets)> for (Left, Right)
where
    Left: Exports<Root, Event, Families, LeftTargets>,
    Right: Exports<Root, Event, Families, RightTargets>,
{
    type Controls = (Left::Controls, Right::Controls);
    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        targets: &(LeftTargets, RightTargets),
        addresses: &mut Vec<MailAddr>,
        identity: &mut IdentityPreflight<'_>,
    ) -> Result<Self::Controls, ()> {
        Ok((
            self.0
                .preflight(application, &targets.0, addresses, identity)?,
            self.1
                .preflight(application, &targets.1, addresses, identity)?,
        ))
    }
    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        self.0.declare(session).await?;
        if self.1.declare(session).await.is_err() {
            self.0.withdraw().await;
            return Err(());
        }
        Ok(())
    }
    async fn withdraw(&mut self) {
        tokio::join!(self.0.withdraw(), self.1.withdraw());
    }
    async fn serve(
        &mut self,
        (left, right): Self::Controls,
        runtime: String,
        joined: Shared<oneshot::Receiver<()>>,
    ) {
        tokio::join!(
            self.0.serve(left, runtime.clone(), joined.clone()),
            self.1.serve(right, runtime, joined)
        );
    }
}
