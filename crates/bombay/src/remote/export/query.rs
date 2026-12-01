use super::declaration::{Commands, Delivery, Reception, Target as ActorTarget};
use super::request::{Custody, ExportRequest, Identity, discard_query};
use super::{Export, ExportError, ExportLimits, RefusalRetention, RequestKey};
use crate::address::MailAddr;
use crate::domain::auth::{PayloadMatch, compare_protected_bytes};
use crate::interface::{ActorInterface, ApplicationHandle, ApplicationLifecycle};
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::observe;
use crate::remote::verification::{poll_verification, provide};
use crate::remote::{IngressError, json, try_retain};
use crate::{ActorRetirementReport, InstalledActor};
use behavior::{EstablishedRecipient, Protocol};
use communication::Capacity;
use core::future::{Future, IntoFuture, poll_fn};
use core::marker::PhantomData;
use core::pin::pin;
use futures_util::{
    StreamExt,
    future::{OptionFuture, Shared},
    stream::FuturesUnordered,
};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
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
            withdrawal_authority: Some(withdrawal_authority),
            withdrawal_intent,
            ingress: Arc::new(Mutex::new(Vec::new())),
            entries: RefCell::new(Vec::new()),
            active: None,
            declaration: RefCell::new(None),
        }
    }
    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::await_holding_refcell_ref,
        reason = "explicit inputs and one producer preserve immutable receipt/encoding and exclusive native custody across awaits; authority guards end before each await"
    )]
    async fn request<Control>(
        &self,
        row: usize,
        issuer: Weak<Semaphore>,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
        control: &Control,
        runtime: &str,
        ending: impl Future<Output = ActorRetirementReport>,
        joined: Shared<oneshot::Receiver<()>>,
    ) where
        Declarations: Delivery<Native, Control>,
        Control: Retirement,
    {
        let custody = Rc::clone(
            &self.entries.borrow()[row]
                .as_ref()
                .expect("an active producer owns its occupied request")
                .custody,
        );
        let (key, _, limits, _, verify, protect, same_request, current_request, current_reply) =
            &self.inputs;
        if let Err(cause) = json::check(&custody.original.0, &custody.original.1, limits) {
            *custody.refusal.borrow_mut() = Some(ExportError::Json { cause });
            return;
        }
        provide(
            || verify(&custody.original.0, &custody.original.1),
            &custody.verified,
            &custody.verification_factory,
            &custody.verification_poll,
            &custody.verification_disposal,
            joined.clone(),
        )
        .await;
        if custody.verification_factory.borrow().is_some()
            || custody.verification_poll.borrow().is_some()
            || custody.verification_disposal.borrow().is_some()
        {
            return;
        }
        let verified = custody.verified.borrow();
        let Some(Ok(receipt)) = verified.as_ref() else {
            return;
        };
        let target = interface.api().clone().interpret(&mut ExtractLocalEndpoint);
        let address = target.address();
        let permission = match current_request(receipt, runtime, address) {
            Ok(permission) => permission,
            Err(cause) => {
                *custody.request_refusal.borrow_mut() = Some(cause);
                return;
            }
        };
        let canonical = self.entries.borrow().iter().flatten().find_map(|request| {
            let identity = request.custody.identity.borrow();
            let Identity::Canonical(key) = &*identity else {
                return None;
            };
            let verified = request.custody.verified.borrow();
            let Some(Ok(original)) = verified.as_ref() else {
                return None;
            };
            same_request(original, receipt).then(|| RequestKey {
                issuer: key.issuer.clone(),
                row: key.row,
                protocol: PhantomData,
            })
        });
        if let Some(canonical) = canonical {
            let original = Rc::clone(
                &self.entries.borrow()[canonical.row]
                    .as_ref()
                    .expect("issued keys keep their occupied positions")
                    .custody,
            );
            match compare_protected_bytes(&original.original.0, &custody.original.0) {
                PayloadMatch::IdenticalBytes => {}
                PayloadMatch::ConflictingBytes => {
                    *custody.refusal.borrow_mut() = Some(ExportError::Conflict);
                    return;
                }
            }
            // A cached reply has no native attempt. Its reply policy must
            // acquire its own authority loan after request permission ends.
            drop(permission);
            let verified = original.verified.borrow();
            if let Some(Ok(receipt)) = verified.as_ref()
                && let Err(cause) = current_reply(receipt, runtime, address)
            {
                *custody.reply_refusal.borrow_mut() = Some(cause);
                return;
            }
            *custody.identity.borrow_mut() = Identity::Duplicate(canonical);
            return;
        }
        let Some(native) = self.decode_request(&custody) else {
            return;
        };
        *custody.native.borrow_mut() = Some(native);
        {
            let mut native = custody.native.borrow_mut();
            let Some(native) = native.as_mut() else {
                return;
            };
            if matches!(self.declarations.prepare(native, interface), Some(Err(_))) {
                return;
            }
            let attempt = match self.declarations.prepare_attempt(native, control, || {
                *custody.identity.borrow_mut() = Identity::Canonical(RequestKey {
                    issuer,
                    row,
                    protocol: PhantomData,
                });
            }) {
                Ok(Some(attempt)) => attempt,
                Ok(None) => return,
                Err(cause) => {
                    *custody.refusal.borrow_mut() = Some(cause);
                    return;
                }
            };
            drop(permission);
            let permission = match current_request(receipt, runtime, address) {
                Ok(permission) => permission,
                Err(cause) => {
                    *custody.request_refusal.borrow_mut() = Some(cause);
                    return;
                }
            };
            attempt();
            drop(permission);
        }
        let mut ending = pin!(ending);
        let mut retired = pin!(OptionFuture::from(control.retirement()));
        while {
            let native = custody.native.borrow();
            let Some(native) = native.as_ref() else {
                return;
            };
            self.declarations.is_full(native)
        } {
            tokio::select! {
                biased;
                Some(_) = &mut retired => return,
                _ = &mut ending => return,
                capacity = target.wait_for_capacity() => match capacity {
                    // Both observations require fresh authority and an actual
                    // nonwaiting call; neither establishes its native result.
                    Capacity::Available | Capacity::Closed => {}
                },
            }
            {
                let mut native = custody.native.borrow_mut();
                let Some(native) = native.as_mut() else {
                    return;
                };
                let attempt = match self.declarations.prepare_attempt(native, control, || {}) {
                    Ok(Some(attempt)) => attempt,
                    Ok(None) => return,
                    Err(cause) => {
                        *custody.refusal.borrow_mut() = Some(cause);
                        return;
                    }
                };
                let permission = match current_request(receipt, runtime, address) {
                    Ok(permission) => permission,
                    Err(cause) => {
                        *custody.request_refusal.borrow_mut() = Some(cause);
                        return;
                    }
                };
                attempt();
                drop(permission);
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
        let permission = match current_reply(receipt, runtime, address) {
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
        provide(
            || protect(encoded, receipt),
            &custody.protection,
            &custody.protection_factory,
            &custody.protection_poll,
            &custody.protection_disposal,
            joined,
        )
        .await;
        let _ = key;
    }
    fn publish(&self, runtime: &str, address: MailAddr) {
        for request in self.entries.borrow().iter().flatten() {
            let custody = &request.custody;
            if custody.completed.borrow().is_none() || custody.query.borrow().is_none() {
                continue;
            }
            let identity = custody.identity.borrow();
            let original = match &*identity {
                Identity::Unassigned => {
                    discard_query(custody.query.borrow_mut().take());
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
            let encoded = original.encoding.borrow();
            let protected = original.protection.borrow();
            if original.protection_factory.borrow().is_none()
                && original.protection_poll.borrow().is_none()
                && original.protection_disposal.borrow().is_none()
                && let (Some(Ok(receipt)), Some(Ok(encoded)), Some(Ok(proof))) =
                    (verified.as_ref(), encoded.as_ref(), protected.as_ref())
            {
                match (self.inputs.8)(receipt, runtime, address) {
                    Ok(permission) => {
                        if let Some((query, _permit)) = custody.query.borrow().as_ref() {
                            custody.publications.borrow_mut().push(
                                query
                                    .reply(&self.inputs.0, encoded.to_vec())
                                    .attachment(proof.to_vec())
                                    .wait(),
                            );
                        }
                        drop(permission);
                    }
                    Err(cause) => *custody.reply_refusal.borrow_mut() = Some(cause),
                }
            }
            discard_query(custody.query.borrow_mut().take());
        }
    }
    fn discharge(&self) {
        match self.inputs.1.refusals {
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
                    || custody.verification_factory.borrow().is_some()
                    || custody.verification_poll.borrow().is_some()
                    || custody.verification_disposal.borrow().is_some()
                    || custody.protection_factory.borrow().is_some()
                    || custody.protection_poll.borrow().is_some()
                    || custody.protection_disposal.borrow().is_some()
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
                Ok(original) => {
                    // No entries/custody loan survives here. The slot is vacant
                    // before user Drop; only serving's caught poll calls this.
                    drop(original);
                }
            }
        }
    }
    fn decode_request(
        &self,
        custody: &Custody<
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
    ) -> Option<Native> {
        *custody.decoded.borrow_mut() = Some((self.inputs.3)(&custody.original.0));
        let decoded = custody.decoded.borrow_mut().take();
        let input = match decoded {
            Some(Ok(input)) => input,
            original => {
                *custody.decoded.borrow_mut() = original;
                return None;
            }
        };
        let native = match self.declarations.select(input) {
            Ok(native) => native,
            Err(input) => {
                *custody.decoded.borrow_mut() = Some(Ok(input));
                return None;
            }
        };
        Some(native)
    }

    fn retain_query(&self, query: Query, permit: OwnedSemaphorePermit) -> Option<usize> {
        let vacancy = self.entries.borrow().iter().position(Option::is_none);
        if vacancy.is_none() && self.entries.borrow().len() == self.inputs.1.retained_requests.get()
        {
            discard_query(Some((query, permit)));
            retain_diagnostic(
                &self.ingress,
                self.inputs.1.diagnostics.get(),
                ExportError::RetentionCapacity,
            );
            return None;
        }
        let refusal = if query
            .payload()
            .is_some_and(|bytes| bytes.len() > self.inputs.2.input_bytes.get())
        {
            Some(json::Error::InputBytes)
        } else if query
            .attachment()
            .is_some_and(|bytes| bytes.len() > self.inputs.2.proof_bytes.get())
        {
            Some(json::Error::ProofBytes)
        } else {
            None
        };
        if let Some(cause) = refusal {
            discard_query(Some((query, permit)));
            retain_diagnostic(
                &self.ingress,
                self.inputs.1.diagnostics.get(),
                ExportError::Json { cause },
            );
            return None;
        }
        let raw = query
            .payload()
            .map(|bytes| bytes.to_bytes().into_owned().into_boxed_slice())
            .unwrap_or_default();
        let proof = query
            .attachment()
            .map(|bytes| bytes.to_bytes().into_owned().into_boxed_slice())
            .unwrap_or_default();
        let original = Some(ExportRequest::new((raw, proof), (query, permit)));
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
        Declarations: Delivery<Native, Control>,
        Control: Retirement,
    {
        let (mut incoming, issuer) = self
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
                    let Some((query, permit)) = original else { break; };
                    let Some(row) = self.retain_query(query, permit) else {
                        continue;
                    };
                    let custody = Rc::clone(&self.entries.borrow()[row].as_ref().expect("new requests occupy their selected position").custody);
                    let issuer = issuer.clone();
                    let interface = &interface;
                    let control = &control;
                    let runtime = &runtime;
                    let export = &*self;
                    let ending = application.retirement();
                    let joined = joined.clone();
                    requests.push(async move {
                        let mut operation = pin!(export.request(row, issuer, interface, control, runtime, ending, joined));
                        poll_fn(|cx| poll_verification(operation.as_mut(), &mut custody.completed.borrow_mut(), cx)).await;
                    });
                }
            }
        }
        let declaration = self.declaration.borrow_mut().take();
        let withdrawal = match declaration {
            Some(queryable) => Some(queryable.undeclare().await),
            None => None,
        };
        incoming.close();
        while let Ok(original) = incoming.try_recv() {
            discard_query(Some(original));
        }
        while let Some(()) = requests.next().await {
            self.publish(&runtime, address);
        }
        drop(requests);
        self.complete_withdrawal(withdrawal);
        self.drain().await;
    }
    #[expect(
        clippy::await_holding_refcell_ref,
        reason = "after all producers end, terminal iteration borrows each native owner until its actual replies and EOF are retained"
    )]
    async fn drain(&self) {
        for request in self.entries.borrow().iter().flatten() {
            let custody = Rc::clone(&request.custody);
            discard_query(custody.query.borrow_mut().take());
            if let Some(native) = custody.native.borrow_mut().as_mut()
                && let Some(draining) = self.declarations.drain(native)
            {
                draining.await;
            }
        }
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
    type Controls = (
        ActorInterface<EstablishedRecipient<Target>>,
        Endpoint::Control,
        ApplicationLifecycle<Root, Event>,
    );
    fn preflight(
        &mut self,
        application: &ApplicationHandle<Root, Event, Families>,
        target: &Endpoint,
        addresses: &mut Vec<MailAddr>,
    ) -> Result<Self::Controls, ()> {
        let result = target.bind(application).and_then(|controls| {
            let address = application.actor_address(controls.0.api())?;
            if addresses.contains(&address) {
                Err(ExportError::DuplicateTarget)
            } else {
                addresses.push(address);
                Ok(controls)
            }
        });
        result
            .map(|(interface, control)| (interface, control, application.lifecycle()))
            .map_err(|cause| {
                self.startup = Some(Err(cause));
            })
    }
    async fn declare(&mut self, session: &Session) -> Result<(), ()> {
        let (_, limits, ..) = &self.inputs;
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
            .declare_queryable(&self.inputs.0)
            .callback(move |query| {
                if let Err(original) = try_retain(&publication, &capacity, query) {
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
                            discard_query(Some(original));
                            cause
                        }
                    };
                    retain_diagnostic(&ingress, maximum, cause);
                }
            })
            .await;
        match declaration {
            Ok(queryable) => {
                *self.declaration.borrow_mut() = Some(queryable);
                self.active = Some((received, issuer));
                self.startup = Some(Ok(()));
                Ok(())
            }
            Err(cause) => {
                self.startup = Some(Err(ExportError::Declaration { cause }));
                Err(())
            }
        }
    }
    async fn withdraw(&mut self) {
        let declaration = self.declaration.borrow_mut().take();
        let withdrawal = match declaration {
            Some(queryable) => Some(queryable.undeclare().await),
            None => None,
        };
        if let Some((mut incoming, _)) = self.active.take() {
            incoming.close();
            while let Ok(original) = incoming.try_recv() {
                discard_query(Some(original));
            }
        }
        self.complete_withdrawal(withdrawal);
        self.drain().await;
    }
    fn serve(
        &mut self,
        (interface, control, application): Self::Controls,
        runtime: String,
        joined: Shared<oneshot::Receiver<()>>,
    ) -> impl Future<Output = ()> {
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
    ) -> Result<Self::Controls, ()> {
        Ok((
            self.0.preflight(application, &targets.0, addresses)?,
            self.1.preflight(application, &targets.1, addresses)?,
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
