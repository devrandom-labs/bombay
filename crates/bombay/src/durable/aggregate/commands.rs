//! Commands, recovery and lifecycle of a writable aggregate Entity reference.

use mnesis::{Handle, Version};

use crate::entity::{EntityRetirementError, Passivation, RetirementMode};
use crate::ports::outbox::{OutboxDraft, OwnedDeliveryToken, OwnedStreamScope};
use crate::ports::reminder::{
    OwnedReminderToken, ReminderDispatch, ReminderDraft, ReminderRefusal,
};

use super::super::family_port::{ErasedCommand, FreshOfferKind};
use super::super::saga::reaction::ReactionOrigin;
use super::super::{
    Accepted, CommandGeneration, CommandOffer, Decision, DurableRequest, Hosted, HostingEpoch,
    OrdinaryCommandId, Resolution, Typed,
};
use super::{EntityError, EntityRef, ReadWrite, SubmittedIdentity};

/// Borrowed inbound outbox delivery envelope for recipient transactional deduplication (`OUT-05`).
#[must_use]
#[derive(Clone, Copy, Debug)]
pub struct OutboxDelivery<'a> {
    /// Immutable delivery token emitted by the origin command.
    pub token: &'a OwnedDeliveryToken,
    /// Canonical payload bytes carried by the outbox intent.
    pub payload: &'a [u8],
}

/// The result of a command carrying a caller-chosen identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Handled<State, Rejection> {
    /// The command ran now.
    Decided(Decision<State, Rejection>),
    /// The same command was committed earlier; it did not run again.
    Recorded(Recorded),
}

/// A command the store committed earlier, read back from its receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Recorded {
    /// Whether the original command appended events.
    pub accepted: Accepted<()>,
    /// The stream version its receipt recorded.
    pub version: Option<Version>,
}

impl<A: Hosted> EntityRef<A, ReadWrite> {
    /// Run one command and return the state it leaves behind.
    ///
    /// A fresh command identity is issued with an empty canonical payload
    /// (`&[]`), opening the stream's first command window when the stream has
    /// none. A domain rejection returns [`Decision::Rejected`] and writes
    /// nothing.
    ///
    /// # Errors
    /// Returns [`EntityError::Uncertain`] carrying the issued `command`
    /// identity when the write was submitted and its outcome is unknown
    /// (resolve with `recover(command, &[])`), and the exact refusal otherwise.
    pub async fn handle<Cmd, const EXTRA: usize>(
        &self,
        command: Cmd,
    ) -> Result<Decision<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        self.family
            .dispatch()
            .execute_fresh(
                &self.id,
                ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
                FreshOfferKind::Empty,
            )
            .await
    }

    /// Run one command and atomically persist `drafts` as outbox intents on the same stream
    /// commit (`OUT-01`).
    ///
    /// Passing an empty `drafts` slice behaves identically to [`handle`](Self::handle).
    /// `drafts` is borrowed so the caller retains it intact for [`recover_with_outbox`](Self::recover_with_outbox)
    /// if the commit returns [`EntityError::Uncertain`].
    ///
    /// # Errors
    /// As [`handle`](Self::handle), plus [`PrepareError::OutboxRequiresEvents`](crate::durable::PrepareError::OutboxRequiresEvents)
    /// if the aggregate accepts a `NoOp` while `drafts` is non-empty.
    pub async fn handle_with_outbox<Cmd, const EXTRA: usize>(
        &self,
        command: Cmd,
        drafts: &[OutboxDraft],
    ) -> Result<Decision<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        self.family
            .dispatch()
            .execute_fresh(
                &self.id,
                ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
                FreshOfferKind::Outbox(drafts),
            )
            .await
    }

    /// Run one command under a caller-chosen identity.
    ///
    /// `payload` is the command's canonical bytes: a retry with the same
    /// identity and bytes returns the recorded answer instead of running
    /// again, and different bytes under one identity are refused.
    ///
    /// # Errors
    /// As [`handle`](Self::handle).
    pub async fn handle_with_id<Cmd, const EXTRA: usize>(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
        command: Cmd,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        self.handle_with_id_and_outbox::<Cmd, EXTRA>(command_id, payload, command, &[])
            .await
    }

    /// Run one command under a caller-chosen identity and atomically persist `drafts` as
    /// outbox intents (`OUT-01`).
    ///
    /// When `drafts` is empty, this produces the exact same receipt and fingerprint as
    /// [`handle_with_id`](Self::handle_with_id). When `drafts` is non-empty, the command
    /// identity is domain-separated over `(payload, drafts)` so retrying with altered
    /// `drafts` is refused as `ConflictingPayload`.
    ///
    /// # Errors
    /// As [`handle_with_outbox`](Self::handle_with_outbox).
    pub async fn handle_with_id_and_outbox<Cmd, const EXTRA: usize>(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
        command: Cmd,
        drafts: &[OutboxDraft],
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let offer = CommandOffer::with_outbox(command_id, payload, drafts);
        let request = DurableRequest::Execute {
            offer,
            command: ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::Ordinary(command_id);
        self.submit(request, submitted).await
    }

    /// Read back the recorded answer of an earlier command, without running it.
    ///
    /// Returns `None` when no record was seen; an overlapping write can still
    /// have committed it.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn recover(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
    ) -> Result<Option<Recorded>, EntityError<A>> {
        self.recover_with_outbox(command_id, payload, &[]).await
    }

    /// Read back the recorded answer of an earlier command submitted with `drafts`,
    /// without running it (`OUT-01`).
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn recover_with_outbox(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
        drafts: &[OutboxDraft],
    ) -> Result<Option<Recorded>, EntityError<A>> {
        let offer = CommandOffer::with_outbox(command_id, payload, drafts);
        self.recorded(offer).await
    }

    /// Execute an inbound outbox delivery inside this Entity's single-writer actor,
    /// deduplicating transactionally by `delivery.token` in the recipient's `PolicyInbox` (`OUT-05`).
    ///
    /// # Errors
    /// Returns [`EntityError::UncertainDelivery`] carrying `delivery.token` when the
    /// recipient write was submitted and its outcome is unknown, and the exact refusal otherwise.
    pub async fn deliver_outbox<Cmd, const EXTRA: usize>(
        &self,
        delivery: OutboxDelivery<'_>,
        command: Cmd,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let token = delivery.token.clone();
        let offer = CommandOffer::outbox_delivery(token.clone(), delivery.payload);
        let request = DurableRequest::Execute {
            offer,
            command: ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::OutboxDelivery(Box::new(token));
        self.submit(request, submitted).await
    }

    /// Read back the recorded answer of an earlier inbound outbox delivery without running it (`OUT-05`).
    ///
    /// Never mutates a pristine recipient stream.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn recover_outbox_delivery(
        &self,
        delivery: OutboxDelivery<'_>,
    ) -> Result<Option<Recorded>, EntityError<A>> {
        let offer = CommandOffer::outbox_delivery(delivery.token.clone(), delivery.payload);
        self.recorded(offer).await
    }

    /// Derive the exact [`OwnedStreamScope`] matching this Entity's native `StreamKey`
    /// for use with [`MnesisOutbox`](crate::durable::MnesisOutbox) and `OutboxRelay`.
    pub fn outbox_scope(&self) -> OwnedStreamScope {
        self.family
            .dispatch()
            .addressing()
            .scope_for_entity_id(self.id.get().as_ref())
    }

    /// Run one command and atomically persist `drafts` as durable reminder mutations on the same
    /// stream commit (`REM-02`).
    ///
    /// Passing an empty `drafts` slice behaves identically to [`handle`](Self::handle).
    /// `drafts` is borrowed so the caller retains it intact for
    /// [`recover_with_reminders`](Self::recover_with_reminders) if the commit returns
    /// [`EntityError::Uncertain`].
    ///
    /// # Errors
    /// As [`handle`](Self::handle), plus [`PrepareError::ReminderRequiresEvents`](crate::durable::PrepareError::ReminderRequiresEvents)
    /// if the aggregate accepts a `NoOp` while `drafts` is non-empty.
    pub async fn handle_with_reminders<Cmd, const EXTRA: usize>(
        &self,
        command: Cmd,
        drafts: &[ReminderDraft],
    ) -> Result<Decision<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        self.family
            .dispatch()
            .execute_fresh(
                &self.id,
                ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
                FreshOfferKind::Reminders(drafts),
            )
            .await
    }

    /// Run one command under a caller-chosen identity and atomically persist `drafts` as
    /// durable reminder mutations (`REM-02`).
    ///
    /// When `drafts` is empty, this produces the exact same receipt and fingerprint as
    /// [`handle_with_id`](Self::handle_with_id). When `drafts` is non-empty, the command
    /// identity is domain-separated over `(payload, drafts)` so retrying with altered
    /// `drafts` is refused as `ConflictingPayload`.
    ///
    /// # Errors
    /// As [`handle_with_reminders`](Self::handle_with_reminders).
    pub async fn handle_with_id_and_reminders<Cmd, const EXTRA: usize>(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
        command: Cmd,
        drafts: &[ReminderDraft],
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let offer = CommandOffer::with_reminders(command_id, payload, drafts);
        let request = DurableRequest::Execute {
            offer,
            command: ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::Ordinary(command_id);
        self.submit(request, submitted).await
    }

    /// Read back the recorded answer of an earlier command submitted with reminder `drafts`,
    /// without running it (`REM-02`).
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn recover_with_reminders(
        &self,
        command_id: OrdinaryCommandId,
        payload: &[u8],
        drafts: &[ReminderDraft],
    ) -> Result<Option<Recorded>, EntityError<A>> {
        let offer = CommandOffer::with_reminders(command_id, payload, drafts);
        self.recorded(offer).await
    }

    /// Ensure this Entity holds an active writer claim and hydrated aggregate root, returning its
    /// authoritative [`HostingEpoch`] (`REM-03`, `REM-06`).
    ///
    /// When the Entity already holds an active writer, verifies its policy, epoch, and lease
    /// without bumping the epoch. When cold or passivated, opens the initial window if pristine,
    /// acquires the writer claim, and hydrates the aggregate root.
    ///
    /// # Errors
    /// Returns the exact authority, policy, or replay refusal.
    pub async fn activate(&self) -> Result<HostingEpoch, EntityError<A>> {
        match self.request(DurableRequest::Activate).await? {
            Resolution::Activated(epoch) => Ok(epoch),
            other => Err(EntityError::stopped(other, None)),
        }
    }

    /// Execute a claimed reminder occurrence inside this Entity's single-writer actor with strict
    /// 1:1 `Writer` <-> `HostingEpoch` fencing, idempotent receipt deduplication, and pre-execution
    /// active-claim verification (`REM-05`, `REM-06`).
    ///
    /// # Errors
    /// Returns [`EntityError::ReminderRefused`] on scope/epoch/cancel/reschedule refusals,
    /// [`EntityError::WriterNotActive`] if the Entity is cold/passivated while holding the
    /// dispatch's epoch (wake with [`activate`](Self::activate)), [`EntityError::UncertainReminder`]
    /// if the write was submitted and its outcome is unknown, or the exact store refusal.
    pub async fn deliver_reminder<Cmd, const EXTRA: usize>(
        &self,
        dispatch: &ReminderDispatch,
        command: Cmd,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        if dispatch.scope() != &self.reminder_scope() {
            return Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        }
        let token = dispatch.token().clone();
        let request = DurableRequest::DeliverReminder {
            dispatch: Box::new(dispatch.clone()),
            command: ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::ReminderDelivery(Box::new(token));
        self.submit(request, submitted).await
    }

    /// Read back the recorded answer of an earlier reminder delivery without running it (`REM-05`).
    ///
    /// Never mutates a pristine stream.
    ///
    /// # Errors
    /// Returns [`EntityError::ReminderRefused`] on scope mismatch, or the exact store evidence.
    pub async fn recover_reminder_delivery(
        &self,
        token: &OwnedReminderToken,
        original: &[u8],
    ) -> Result<Option<Recorded>, EntityError<A>> {
        if token.key().scope() != &self.reminder_scope() {
            return Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        }
        let offer = CommandOffer::reminder_delivery(token.clone(), original);
        self.recorded(offer).await
    }

    /// Derive the exact [`OwnedStreamScope`] matching this Entity's native `StreamKey`
    /// for use with [`MnesisReminders`](crate::durable::MnesisReminders) and `ReminderDispatcher`.
    pub fn reminder_scope(&self) -> OwnedStreamScope {
        self.family
            .dispatch()
            .addressing()
            .scope_for_entity_id(self.id.get().as_ref())
    }

    /// Issue a fresh command identity, opening the first command window of a
    /// pristine stream.
    ///
    /// # Errors
    /// Returns the issuance or window failure.
    pub async fn issue_command_id(&self) -> Result<OrdinaryCommandId, EntityError<A>> {
        self.family.dispatch().issue_command_id(&self.id).await
    }

    /// Advance the command window: issue from `issued`, and expire every
    /// generation through `expired`.
    ///
    /// # Errors
    /// Returns the authoritative refusal, a read error, or an uncertain write.
    pub async fn advance_window(
        &self,
        issued: CommandGeneration,
        expired: Option<CommandGeneration>,
    ) -> Result<(), EntityError<A>> {
        self.family
            .dispatch()
            .advance_window(&self.id, issued, expired)
            .await
    }

    /// Retire this Entity's actor once it is idle; its next call activates a
    /// fresh actor that rehydrates from the store.
    #[must_use]
    pub fn passivate(&self) -> Passivation {
        self.family.dispatch().passivate(self.id.get())
    }

    /// Retire this Entity's actor now and wait until it has retired.
    ///
    /// # Errors
    /// Returns the directory's retirement refusal.
    pub async fn retire(&self) -> Result<RetirementMode, EntityRetirementError> {
        self.family.dispatch().retire(self.id.get()).await
    }

    /// Submit the saga reaction to the upstream event `origin` names, deduplicated by the
    /// receipt that origin derives.
    pub(crate) async fn react(
        &self,
        origin: ReactionOrigin,
        command: ErasedCommand<A>,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>> {
        let submitted = SubmittedIdentity::SagaReaction {
            origin_stream: origin.stream().clone(),
            origin_version: origin.version(),
        };
        let request = DurableRequest::Execute {
            offer: CommandOffer::saga_reaction(origin),
            command,
        };
        self.submit(request, submitted).await
    }

    /// Submit one write and translate its resolution into the caller's answer.
    async fn submit(
        &self,
        request: DurableRequest<A>,
        submitted: SubmittedIdentity,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>> {
        self.family
            .dispatch()
            .submit(&self.id, request, submitted)
            .await
    }

    /// Read back the record of `offer` without running or writing anything.
    async fn recorded(&self, offer: CommandOffer) -> Result<Option<Recorded>, EntityError<A>> {
        match self.request(DurableRequest::Recover(offer)).await? {
            Resolution::Recovered { accepted, version } => Ok(Some(Recorded { accepted, version })),
            Resolution::Missing => Ok(None),
            other => Err(EntityError::stopped(other, None)),
        }
    }
}
