use super::query::Retirement;
use super::{Attempt, ExportError};
use crate::TrySendError;
use crate::address::MailAddr;
use crate::interface::{
    ActorInterface, ApplicationClient, ApplicationHandle, ApplicationLifecycle, ApplicationSender,
    ClientTargetError, ExternalActorError,
};
use crate::local::endpoint::{ExtractLocalEndpoint, InstalledActor};
use crate::ports::identity::{Operation, OperationName, OperationPermission, VerifiedEvidence};
use crate::terminal::ActorRetirementReport;
use behavior::{
    Behavior, EstablishedActor, EstablishedRecipient, Ingress, InjectEvent, Protocol, User,
};
use behavior_actors::{ShutdownRejection, ShutdownRequested};
use core::fmt;
use core::future::{Future, Ready, poll_fn};
use core::marker::PhantomData;
use core::mem;
use core::pin::pin;
use core::task::Poll;
use futures_util::future::{Either, OptionFuture};

/// Pure operation selection and reply encoding for one reply role.
pub struct Reply<Input, Target, Replies, Projection, Encode> {
    projection: Projection,
    encode: Encode,
    protocol: PhantomData<fn(Input) -> (Target, Replies)>,
}
/// Pure operation selection and acknowledgement encoding without a reply endpoint.
pub struct Submission<Input, Target, Projection, Encode> {
    projection: Projection,
    encode: Encode,
    protocol: PhantomData<fn(Input) -> Target>,
}
/// Pure operation selection and encoding using the exact target's shutdown capability.
pub struct Stop<Input, Path, Projection, Encode> {
    projection: Projection,
    encode: Encode,
    protocol: PhantomData<fn(Input, Path)>,
}

pub fn reply<Input, Target, Replies, Projection, Encode>(
    projection: Projection,
    encode: Encode,
) -> Reply<Input, Target, Replies, Projection, Encode> {
    Reply {
        projection,
        encode,
        protocol: PhantomData,
    }
}
pub fn submission<Input, Target, Projection, Encode>(
    projection: Projection,
    encode: Encode,
) -> Submission<Input, Target, Projection, Encode> {
    Submission {
        projection,
        encode,
        protocol: PhantomData,
    }
}
pub fn stop<Input, Path, Projection, Encode>(
    projection: Projection,
    encode: Encode,
) -> Stop<Input, Path, Projection, Encode> {
    Stop {
        projection,
        encode,
        protocol: PhantomData,
    }
}

type ClientAcquisition<Target, Replies> = Attempt<
    Result<
        ApplicationClient<EstablishedRecipient<Target>, Replies>,
        ClientTargetError<EstablishedRecipient<Target>>,
    >,
>;
type SenderAcquisition<Target> = Attempt<
    Result<
        ApplicationSender<EstablishedRecipient<Target>>,
        ClientTargetError<EstablishedRecipient<Target>>,
    >,
>;

/// The values a reply operation retains: its command, native client and replies.
pub struct ReplyOriginal<Target, Replies, Constructor>
where
    Target: Protocol<Addr = MailAddr>,
    Replies: Protocol<Addr = MailAddr>,
{
    /// `Left` is the unused constructor, `Right` the built command that still awaits entry.
    /// `None` once native entry was attempted: the command is then in the mailbox
    /// (`admission` is `Returned(Ok(()))`), inside the returned `TrySendError` (`Full` or
    /// `Closed`), or of unknown fate (`Uncertain`). Also `None`, with `admission` still
    /// `Unattempted`, if the canonical publication or the constructor unwound.
    pub construction: Option<Either<Constructor, Target::Msg>>,
    /// Acquisition of the typed native client.
    pub client: ClientAcquisition<Target, Replies>,
    /// Nonwaiting native mailbox entry.
    pub admission: Attempt<Result<(), TrySendError<Target::Msg>>>,
    /// `None`: no reception completed. `Some(None)`: the reply channel ended without a reply.
    pub received: Option<Option<User<MailAddr, Replies::Msg>>>,
    /// Receptions drained when the export stops serving, in order: those after `received`,
    /// or all of them if `received` is `None`. Ends with `None` only if draining completed.
    pub tail: Vec<Option<User<MailAddr, Replies::Msg>>>,
}

/// The values a submission retains. It has no reply path.
pub struct SubmissionOriginal<Target, Constructor>
where
    Target: Protocol<Addr = MailAddr>,
{
    /// `Left` is the unused constructor, `Right` the built command that still awaits entry.
    /// `None` once native entry was attempted: the command is then in the mailbox
    /// (`admission` is `Returned(Ok(()))`), inside the returned `TrySendError` (`Full` or
    /// `Closed`), or of unknown fate (`Uncertain`). Also `None`, with `admission` still
    /// `Unattempted`, if the canonical publication or the constructor unwound.
    pub construction: Option<Either<Constructor, Target::Msg>>,
    /// Acquisition of the typed native sender.
    pub sender: SenderAcquisition<Target>,
    /// Nonwaiting native mailbox entry.
    pub admission: Attempt<Result<(), TrySendError<Target::Msg>>>,
}

/// The values a stop operation retains.
pub struct StopOriginal {
    /// The shutdown request returned by the target's lifecycle capability.
    pub admission: Attempt<Result<(), ShutdownRejection>>,
    /// The target's retirement report, once it was received.
    pub retirement: Option<ActorRetirementReport>,
}

impl<Target, Replies, Constructor> fmt::Debug for ReplyOriginal<Target, Replies, Constructor>
where
    Target: Protocol<Addr = MailAddr>,
    Replies: Protocol<Addr = MailAddr>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplyOriginal")
            .finish_non_exhaustive()
    }
}

impl<Target, Constructor> fmt::Debug for SubmissionOriginal<Target, Constructor>
where
    Target: Protocol<Addr = MailAddr>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SubmissionOriginal")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for StopOriginal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StopOriginal")
            .finish_non_exhaustive()
    }
}

impl<Message> Attempt<Result<(), TrySendError<Message>>> {
    fn is_full(&self) -> bool {
        matches!(self, Self::Returned(Err(TrySendError::Full(_))))
    }

    pub(super) fn prepare_send<'native, Constructor: 'native>(
        &'native mut self,
        construction: &'native mut Option<Either<Constructor, Message>>,
        send: impl FnOnce(Message) -> Result<(), TrySendError<Message>> + 'native,
    ) -> Option<impl FnOnce() + 'native> {
        match construction {
            Some(Either::Right(_)) if matches!(self, Self::Unattempted) => {}
            None if self.is_full() => {}
            _ => return None,
        }

        // Keep custody until the caller checks permission and invokes the send.
        Some(move || {
            let ((Some(Either::Right(command)), Self::Unattempted)
            | (None, Self::Returned(Err(TrySendError::Full(command))))) =
                (construction.take(), mem::replace(self, Self::Uncertain))
            else {
                unreachable!("only a staged command or native Full enters admission");
            };
            *self = Self::Returned(send(command));
        })
    }
}

pub(super) trait Commands<Input, Receipt, Target: Protocol<Addr = MailAddr>> {
    type Native;
    type EncodingError;
    fn select(&self, input: Input) -> Result<Self::Native, Input>;
    fn is_full(&self, native: &Self::Native) -> bool;
    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>>;
    fn encode(
        &self,
        receipt: &Receipt,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, Self::EncodingError>>;
}
pub(super) trait Delivery<Native, Control> {
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut Native,
        control: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError>;
    fn receive<'native>(
        &'native self,
        native: &'native mut Native,
        control: &'native Control,
        ending: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native>;
}
pub(super) trait Reception<Native> {
    fn drain<'native>(
        &'native self,
        native: &'native mut Native,
    ) -> Option<impl Future<Output = ()> + 'native>;
}

impl<Input, Receipt, Target, Replies, Projection, Encode, Constructor, EncodingError>
    Commands<Input, Receipt, Target> for Reply<Input, Target, Replies, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Target::Msg: Send + 'static,
    Replies: Protocol<Addr = MailAddr>,
    Replies::Msg: Send,
    Projection: Fn(Input) -> Result<Constructor, Input>,
    Constructor: FnOnce(EstablishedRecipient<Replies>) -> Target::Msg,
    Encode: Fn(&Receipt, &User<MailAddr, Replies::Msg>) -> Result<Box<[u8]>, EncodingError>,
{
    type Native = ReplyOriginal<Target, Replies, Constructor>;
    type EncodingError = EncodingError;
    fn is_full(&self, native: &Self::Native) -> bool {
        native.admission.is_full()
    }
    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        (self.projection)(input).map(|constructor| ReplyOriginal {
            construction: Some(Either::Left(constructor)),
            client: Attempt::Unattempted,
            admission: Attempt::Unattempted,
            received: None,
            tail: Vec::new(),
        })
    }
    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        native.client = Attempt::Uncertain;
        native.client = Attempt::Returned(interface.client_to(interface.api().clone()));
        match &native.client {
            Attempt::Returned(Ok(_)) => Some(Ok(())),
            Attempt::Returned(Err(ClientTargetError { cause, .. })) => Some(Err(cause)),
            Attempt::Unattempted | Attempt::Uncertain => None,
        }
    }
    fn encode(
        &self,
        receipt: &Receipt,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, EncodingError>> {
        native
            .received
            .as_ref()?
            .as_ref()
            .map(|reply| (self.encode)(receipt, reply))
    }
}
impl<Input, Target, Replies, Projection, Encode, Constructor, Control>
    Delivery<ReplyOriginal<Target, Replies, Constructor>, Control>
    for Reply<Input, Target, Replies, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Target::Msg: Send + 'static,
    Replies: Protocol<Addr = MailAddr>,
    Replies::Msg: Send,
    Constructor: FnOnce(EstablishedRecipient<Replies>) -> Target::Msg,
    Control: Retirement,
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut ReplyOriginal<Target, Replies, Constructor>,
        _: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        let ReplyOriginal {
            construction,
            client,
            admission,
            ..
        } = native;
        let Attempt::Returned(Ok(client)) = client else {
            return Ok(None);
        };
        if let Some(original) = construction.take() {
            *construction = Some(Either::Right(match original {
                Either::Left(constructor) => {
                    canonical();
                    constructor(client.recipient())
                }
                Either::Right(command) => command,
            }));
        }
        Ok(admission.prepare_send(construction, |command| client.try_send(command)))
    }
    fn receive<'native>(
        &'native self,
        native: &'native mut ReplyOriginal<Target, Replies, Constructor>,
        control: &'native Control,
        ending: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        let ReplyOriginal {
            client,
            admission,
            received,
            ..
        } = native;
        if !matches!(admission, Attempt::Uncertain | Attempt::Returned(Ok(()))) {
            return None;
        }
        let Attempt::Returned(Ok(client)) = client else {
            return None;
        };
        Some(async move {
            let original = {
                let mut receiving = pin!(client.receive());
                let mut retired = pin!(OptionFuture::from(control.retirement()));
                tokio::select! {
                    biased;
                    original = &mut receiving => Some(original),
                    Some(_) = &mut retired => None,
                    _ = ending => None,
                }
            };
            *received = Some(if let Some(original) = original {
                original
            } else {
                client.close_admission();
                client.receive().await
            });
        })
    }
}
impl<Input, Target, Replies, Projection, Encode, Constructor>
    Reception<ReplyOriginal<Target, Replies, Constructor>>
    for Reply<Input, Target, Replies, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Replies: Protocol<Addr = MailAddr>,
    Replies::Msg: Send,
{
    fn drain<'native>(
        &'native self,
        native: &'native mut ReplyOriginal<Target, Replies, Constructor>,
    ) -> Option<impl Future<Output = ()> + 'native> {
        let ReplyOriginal {
            client,
            received,
            tail,
            ..
        } = native;
        if matches!(received, Some(None)) {
            return None;
        }
        let Attempt::Returned(Ok(client)) = client else {
            return None;
        };
        Some(async move {
            client.close_admission();
            while !matches!(tail.last(), Some(None)) {
                let mut receiving = pin!(client.receive());
                poll_fn(|cx| match receiving.as_mut().poll(cx) {
                    Poll::Ready(original) => {
                        tail.push(original);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
            }
        })
    }
}

impl<Input, Receipt, Target, Projection, Encode, Constructor, EncodingError>
    Commands<Input, Receipt, Target> for Submission<Input, Target, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Target::Msg: Send + 'static,
    Projection: Fn(Input) -> Result<Constructor, Input>,
    Constructor: FnOnce() -> Target::Msg,
    Encode: Fn(
        &Receipt,
        &Attempt<Result<(), TrySendError<Target::Msg>>>,
    ) -> Result<Box<[u8]>, EncodingError>,
{
    type Native = SubmissionOriginal<Target, Constructor>;
    type EncodingError = EncodingError;
    fn is_full(&self, native: &Self::Native) -> bool {
        native.admission.is_full()
    }
    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        (self.projection)(input).map(|constructor| SubmissionOriginal {
            construction: Some(Either::Left(constructor)),
            sender: Attempt::Unattempted,
            admission: Attempt::Unattempted,
        })
    }
    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        native.sender = Attempt::Uncertain;
        native.sender = Attempt::Returned(interface.sender_to(interface.api().clone()));
        match &native.sender {
            Attempt::Returned(Ok(_)) => Some(Ok(())),
            Attempt::Returned(Err(ClientTargetError { cause, .. })) => Some(Err(cause)),
            Attempt::Unattempted | Attempt::Uncertain => None,
        }
    }
    fn encode(
        &self,
        receipt: &Receipt,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, EncodingError>> {
        Some((self.encode)(receipt, &native.admission))
    }
}
impl<Input, Target, Projection, Encode, Constructor, Control>
    Delivery<SubmissionOriginal<Target, Constructor>, Control>
    for Submission<Input, Target, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Target::Msg: Send + 'static,
    Constructor: FnOnce() -> Target::Msg,
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut SubmissionOriginal<Target, Constructor>,
        _: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        let SubmissionOriginal {
            construction,
            sender,
            admission,
        } = native;
        let Attempt::Returned(Ok(sender)) = sender else {
            return Ok(None);
        };
        if let Some(original) = construction.take() {
            *construction = Some(Either::Right(match original {
                Either::Left(constructor) => {
                    canonical();
                    constructor()
                }
                Either::Right(command) => command,
            }));
        }
        Ok(admission.prepare_send(construction, |command| sender.try_send(command)))
    }
    fn receive<'native>(
        &'native self,
        _: &'native mut SubmissionOriginal<Target, Constructor>,
        _: &'native Control,
        _: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        None::<Ready<()>>
    }
}
impl<Input, Target, Projection, Encode, Constructor>
    Reception<SubmissionOriginal<Target, Constructor>>
    for Submission<Input, Target, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
{
    fn drain<'native>(
        &'native self,
        _: &'native mut SubmissionOriginal<Target, Constructor>,
    ) -> Option<impl Future<Output = ()> + 'native> {
        None::<Ready<()>>
    }
}

pub(super) trait Shutdown<Path> {
    fn prepare_shutdown<'native>(
        &'native self,
        admission: &'native mut Attempt<Result<(), ShutdownRejection>>,
        canonical: impl FnOnce() + 'native,
    ) -> Result<impl FnOnce() + 'native, ExportError>;
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>>;
}
impl<P, Event, Path> Shutdown<Path> for Option<ApplicationLifecycle<P, Event>>
where
    P: Protocol<Addr = MailAddr>,
    Event: InjectEvent<ShutdownRequested, Path>,
{
    fn prepare_shutdown<'native>(
        &'native self,
        admission: &'native mut Attempt<Result<(), ShutdownRejection>>,
        canonical: impl FnOnce() + 'native,
    ) -> Result<impl FnOnce() + 'native, ExportError> {
        let Some(control) = self else {
            return Err(ExportError::StopAuthority);
        };
        Ok(move || {
            canonical();
            *admission = Attempt::Uncertain;
            *admission = Attempt::Returned(control.shutdown::<Path>());
        })
    }
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>> {
        self.as_ref().map(ApplicationLifecycle::retirement)
    }
}
impl<B, Path> Shutdown<Path> for InstalledActor<B>
where
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    B::Event: InjectEvent<ShutdownRequested, Path>,
{
    fn prepare_shutdown<'native>(
        &'native self,
        admission: &'native mut Attempt<Result<(), ShutdownRejection>>,
        canonical: impl FnOnce() + 'native,
    ) -> Result<impl FnOnce() + 'native, ExportError> {
        Ok(move || {
            canonical();
            *admission = Attempt::Uncertain;
            *admission =
                Attempt::Returned(self.request_shutdown(Ingress::<ShutdownRequested, Path>::new()));
        })
    }
    fn retirement(&self) -> Option<impl Future<Output = ActorRetirementReport>> {
        Some(self.retirement())
    }
}
impl<Input, Receipt, Target, Path, Projection, Encode, EncodingError>
    Commands<Input, Receipt, Target> for Stop<Input, Path, Projection, Encode>
where
    Target: Protocol<Addr = MailAddr>,
    Projection: Fn(Input) -> Result<(), Input>,
    Encode: Fn(
        &Receipt,
        &Attempt<Result<(), ShutdownRejection>>,
        &Option<ActorRetirementReport>,
    ) -> Result<Box<[u8]>, EncodingError>,
{
    type Native = StopOriginal;
    type EncodingError = EncodingError;
    fn is_full(&self, _: &StopOriginal) -> bool {
        false
    }
    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        (self.projection)(input).map(|()| StopOriginal {
            admission: Attempt::Unattempted,
            retirement: None,
        })
    }
    fn prepare<'native>(
        &self,
        _: &'native mut StopOriginal,
        _: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        None
    }
    fn encode(
        &self,
        receipt: &Receipt,
        native: &StopOriginal,
    ) -> Option<Result<Box<[u8]>, EncodingError>> {
        Some((self.encode)(
            receipt,
            &native.admission,
            &native.retirement,
        ))
    }
}
impl<Input, Path, Projection, Encode, Control: Shutdown<Path>> Delivery<StopOriginal, Control>
    for Stop<Input, Path, Projection, Encode>
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut StopOriginal,
        control: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        control
            .prepare_shutdown(&mut native.admission, canonical)
            .map(Some)
    }
    fn receive<'native>(
        &'native self,
        native: &'native mut StopOriginal,
        control: &'native Control,
        _: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        control.retirement().map(|retirement| async move {
            let mut retirement = pin!(retirement);
            poll_fn(|cx| match retirement.as_mut().poll(cx) {
                Poll::Ready(original) => {
                    native.retirement = Some(original);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
        })
    }
}
impl<Input, Path, Projection, Encode> Reception<StopOriginal>
    for Stop<Input, Path, Projection, Encode>
{
    fn drain<'native>(
        &'native self,
        _: &'native mut StopOriginal,
    ) -> Option<impl Future<Output = ()> + 'native> {
        None::<Ready<()>>
    }
}

impl<Input, Receipt, Target, Left, Right> Commands<Input, Receipt, Target> for (Left, Right)
where
    Target: Protocol<Addr = MailAddr>,
    Left: Commands<Input, Receipt, Target>,
    Right: Commands<Input, Receipt, Target, EncodingError = Left::EncodingError>,
{
    type Native = Either<Left::Native, Right::Native>;
    type EncodingError = Left::EncodingError;
    fn is_full(&self, native: &Self::Native) -> bool {
        match native {
            Either::Left(native) => self.0.is_full(native),
            Either::Right(native) => self.1.is_full(native),
        }
    }
    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        match self.0.select(input) {
            Ok(native) => Ok(Either::Left(native)),
            Err(input) => self.1.select(input).map(Either::Right),
        }
    }
    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        match native {
            Either::Left(native) => self.0.prepare(native, interface),
            Either::Right(native) => self.1.prepare(native, interface),
        }
    }
    fn encode(
        &self,
        receipt: &Receipt,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, Self::EncodingError>> {
        match native {
            Either::Left(native) => self.0.encode(receipt, native),
            Either::Right(native) => self.1.encode(receipt, native),
        }
    }
}
impl<Left, Right, LeftNative, RightNative, Control>
    Delivery<Either<LeftNative, RightNative>, Control> for (Left, Right)
where
    Left: Delivery<LeftNative, Control>,
    Right: Delivery<RightNative, Control>,
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut Either<LeftNative, RightNative>,
        control: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        let attempt = match native {
            Either::Left(native) => self
                .0
                .prepare_attempt(native, control, canonical)?
                .map(Either::Left),
            Either::Right(native) => self
                .1
                .prepare_attempt(native, control, canonical)?
                .map(Either::Right),
        };
        Ok(attempt.map(|attempt| {
            move || match attempt {
                Either::Left(attempt) => attempt(),
                Either::Right(attempt) => attempt(),
            }
        }))
    }
    fn receive<'native>(
        &'native self,
        native: &'native mut Either<LeftNative, RightNative>,
        control: &'native Control,
        ending: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        match native {
            Either::Left(native) => self.0.receive(native, control, ending).map(Either::Left),
            Either::Right(native) => self.1.receive(native, control, ending).map(Either::Right),
        }
    }
}
impl<Left, Right, LeftNative, RightNative> Reception<Either<LeftNative, RightNative>>
    for (Left, Right)
where
    Left: Reception<LeftNative>,
    Right: Reception<RightNative>,
{
    fn drain<'native>(
        &'native self,
        native: &'native mut Either<LeftNative, RightNative>,
    ) -> Option<impl Future<Output = ()> + 'native> {
        match native {
            Either::Left(native) => self.0.drain(native).map(Either::Left),
            Either::Right(native) => self.1.drain(native).map(Either::Right),
        }
    }
}

pub(crate) struct Bound<Target: Protocol<Addr = MailAddr>, Control> {
    pub(crate) interface: ActorInterface<EstablishedRecipient<Target>>,
    pub(crate) control: Control,
}

pub(crate) trait Target<Root: Protocol<Addr = MailAddr>, Event, Families> {
    type Protocol: Protocol<Addr = MailAddr>;
    type Control;
    fn bind(
        &self,
        application: &ApplicationHandle<Root, Event, Families>,
    ) -> Result<Bound<Self::Protocol, Self::Control>, ExportError>;
}
impl<Root: Protocol<Addr = MailAddr>, Event, Families> Target<Root, Event, Families>
    for EstablishedRecipient<Root>
{
    type Protocol = Root;
    type Control = Option<ApplicationLifecycle<Root, Event>>;
    fn bind(
        &self,
        application: &ApplicationHandle<Root, Event, Families>,
    ) -> Result<Bound<Root, Self::Control>, ExportError> {
        application.actor_address(self)?;
        let control = if *self == application.root().established_recipient() {
            Some(application.lifecycle())
        } else {
            None
        };
        Ok(Bound {
            interface: application.interface(self.clone()),
            control,
        })
    }
}
impl<
    Root: Protocol<Addr = MailAddr>,
    Event,
    Families,
    B: Behavior<Protocol: Protocol<Addr = MailAddr>>,
> Target<Root, Event, Families> for EstablishedActor<B>
{
    type Protocol = B::Protocol;
    type Control = InstalledActor<B>;
    fn bind(
        &self,
        application: &ApplicationHandle<Root, Event, Families>,
    ) -> Result<Bound<B::Protocol, Self::Control>, ExportError> {
        let recipient = self.recipient();
        application.actor_address(&recipient)?;
        let control = self.clone().interpret_actor(&mut ExtractLocalEndpoint);
        Ok(Bound {
            interface: application.interface(recipient),
            control,
        })
    }
}

/// Authority required by a submission's configured operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmissionPermission {
    /// Submit a message under the actor's send permission.
    Send,
    /// Submit an administrative command under a distinct permission.
    Administer,
}

/// A native declaration with one independently configured operation.
///
/// Construct through `Reply::with_operation`, `Submission::with_operation`,
/// or `Stop::with_operation` so authorization follows the native command kind.
pub struct OperationDeclaration<Declaration> {
    operation: Operation,
    declaration: Declaration,
}

impl<Declaration> OperationDeclaration<Declaration> {
    pub(super) fn sending(declaration: Declaration, name: OperationName) -> Self {
        Self {
            operation: Operation {
                name,
                permission: OperationPermission::Send,
            },
            declaration,
        }
    }
}

impl<Input, Target, Replies, Projection, Encode> Reply<Input, Target, Replies, Projection, Encode> {
    /// Name this reply operation. Its native mailbox entry requires Send.
    pub fn with_operation(self, name: OperationName) -> OperationDeclaration<Self> {
        OperationDeclaration::sending(self, name)
    }
}

impl<Input, Target, Projection, Encode> Submission<Input, Target, Projection, Encode> {
    /// Name this submission and explicitly choose its native authority.
    pub fn with_operation(
        self,
        name: OperationName,
        permission: SubmissionPermission,
    ) -> OperationDeclaration<Self> {
        let permission = match permission {
            SubmissionPermission::Send => OperationPermission::Send,
            SubmissionPermission::Administer => OperationPermission::Administer,
        };
        OperationDeclaration {
            operation: Operation { name, permission },
            declaration: self,
        }
    }
}

impl<Input, Path, Projection, Encode> Stop<Input, Path, Projection, Encode> {
    /// Name this shutdown operation. It always requires Stop.
    pub fn with_operation(self, name: OperationName) -> OperationDeclaration<Self> {
        OperationDeclaration {
            operation: Operation {
                name,
                permission: OperationPermission::Stop,
            },
            declaration: self,
        }
    }
}

pub(super) struct SelectedOperation<'a, Native> {
    pub operation: &'a Operation,
    pub native: Native,
}

pub(super) trait IdentityCommands<Input, Target: Protocol<Addr = MailAddr>>:
    Commands<Input, VerifiedEvidence, Target>
{
    fn operations(&self) -> impl Iterator<Item = &Operation>;

    fn select_identity(&self, input: Input) -> Result<SelectedOperation<'_, Self::Native>, Input>;
}

impl<Input, Target, Declaration> Commands<Input, VerifiedEvidence, Target>
    for OperationDeclaration<Declaration>
where
    Target: Protocol<Addr = MailAddr>,
    Declaration: Commands<Input, VerifiedEvidence, Target>,
{
    type Native = Declaration::Native;
    type EncodingError = Declaration::EncodingError;

    fn is_full(&self, native: &Self::Native) -> bool {
        self.declaration.is_full(native)
    }

    fn select(&self, input: Input) -> Result<Self::Native, Input> {
        self.declaration.select(input)
    }

    fn prepare<'native>(
        &self,
        native: &'native mut Self::Native,
        interface: &ActorInterface<EstablishedRecipient<Target>>,
    ) -> Option<Result<(), &'native ExternalActorError>> {
        self.declaration.prepare(native, interface)
    }

    fn encode(
        &self,
        receipt: &VerifiedEvidence,
        native: &Self::Native,
    ) -> Option<Result<Box<[u8]>, Self::EncodingError>> {
        self.declaration.encode(receipt, native)
    }
}

impl<Input, Target, Declaration> IdentityCommands<Input, Target>
    for OperationDeclaration<Declaration>
where
    Target: Protocol<Addr = MailAddr>,
    Declaration: Commands<Input, VerifiedEvidence, Target>,
{
    fn operations(&self) -> impl Iterator<Item = &Operation> {
        core::iter::once(&self.operation)
    }

    fn select_identity(&self, input: Input) -> Result<SelectedOperation<'_, Self::Native>, Input> {
        self.declaration
            .select(input)
            .map(|native| SelectedOperation {
                operation: &self.operation,
                native,
            })
    }
}

impl<Input, Target, Left, Right> IdentityCommands<Input, Target> for (Left, Right)
where
    Target: Protocol<Addr = MailAddr>,
    Left: IdentityCommands<Input, Target>,
    Right: IdentityCommands<Input, Target, EncodingError = Left::EncodingError>,
{
    fn operations(&self) -> impl Iterator<Item = &Operation> {
        self.0.operations().chain(self.1.operations())
    }

    fn select_identity(&self, input: Input) -> Result<SelectedOperation<'_, Self::Native>, Input> {
        match self.0.select_identity(input) {
            Ok(selected) => Ok(SelectedOperation {
                operation: selected.operation,
                native: Either::Left(selected.native),
            }),
            Err(input) => self
                .1
                .select_identity(input)
                .map(|selected| SelectedOperation {
                    operation: selected.operation,
                    native: Either::Right(selected.native),
                }),
        }
    }
}

impl<Native, Control, Declaration> Delivery<Native, Control> for OperationDeclaration<Declaration>
where
    Declaration: Delivery<Native, Control>,
{
    fn prepare_attempt<'native>(
        &'native self,
        native: &'native mut Native,
        control: &'native Control,
        canonical: impl FnOnce() + 'native,
    ) -> Result<Option<impl FnOnce() + 'native>, ExportError> {
        self.declaration.prepare_attempt(native, control, canonical)
    }

    fn receive<'native>(
        &'native self,
        native: &'native mut Native,
        control: &'native Control,
        ending: impl Future<Output = ActorRetirementReport> + 'native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        self.declaration.receive(native, control, ending)
    }
}

impl<Native, Declaration> Reception<Native> for OperationDeclaration<Declaration>
where
    Declaration: Reception<Native>,
{
    fn drain<'native>(
        &'native self,
        native: &'native mut Native,
    ) -> Option<impl Future<Output = ()> + 'native> {
        self.declaration.drain(native)
    }
}
