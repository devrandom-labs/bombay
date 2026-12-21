//! The typed handle of one hosted aggregate Entity.

use core::convert::Infallible;
use core::fmt;
use core::num::NonZeroU64;

use mnesis::{Handle, Version};
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{AppendError, JsonCodec, RawEventStore};

use crate::address::ApplicationAddresses;
use crate::entity::durable::{Answer, DurableCall, DurableEntity, InterruptedBy, Interruption};
use crate::entity::{
    AdmissionFailure, Entities, EntityId, EntityRef as Slot, EntityRetirementError, Passivation,
    Refusal, RetirementMode,
};
use crate::interface::{ExternalActorError, call_target};
use crate::local::reply::{ApplicationCallRefusal, CallError};
use crate::ports::outbox::{OutboxDraft, OwnedDeliveryToken, OwnedStreamScope};
use crate::ports::reminder::{
    OwnedReminderToken, ReminderDispatch, ReminderDraft, ReminderRefusal,
};

use super::mnesis_port::{IdOf, Mnesis, ResolutionOf};
use super::placement::Assignments;
use super::replay::{NoSnapshots, SnapshotPolicy};
use super::{
    Accepted, AdvanceError, CommandGeneration, CommandOffer, Decision, DurableRequest, EventCodec,
    Hosted, HostingEpoch, IssueError, OrdinaryCommandId, PolicyError, Resolution, Typed,
};

/// The first command generation a pristine stream opens.
const FIRST: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);

pub(crate) type Hosting<Backend, A, Codec, Authority, Snap = NoSnapshots> =
    DurableEntity<Mnesis<Backend, A, Codec, Authority, Snap>>;

/// One aggregate Entity, addressed by its ID.
///
/// Every call runs inside the Entity's single-writer actor: commands to one
/// ID are serialized, commands to different IDs run concurrently. Obtain it
/// from [`RunningApp::entity`](crate::RunningApp::entity).
#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
pub struct EntityRef<A, Backend, Codec = JsonCodec, Authority = Infallible, Snap = NoSnapshots>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(super) family: Entities<Hosting<Backend, A, Codec, Authority, Snap>>,
    slot: Slot<Hosting<Backend, A, Codec, Authority, Snap>>,
    pub(super) port: Mnesis<Backend, A, Codec, Authority, Snap>,
    pub(super) id: EntityId<IdOf<A>>,
    allocations: ApplicationAddresses,
}

/// Borrowed inbound outbox delivery envelope for recipient transactional deduplication (`OUT-05`).
#[must_use]
#[derive(Clone, Copy, Debug)]
pub struct OutboxDelivery<'a> {
    /// Immutable delivery token emitted by the origin command.
    pub token: &'a OwnedDeliveryToken,
    /// Canonical payload bytes carried by the outbox intent.
    pub payload: &'a [u8],
}

enum SubmittedIdentity {
    Ordinary(OrdinaryCommandId),
    OutboxDelivery(Box<OwnedDeliveryToken>),
    ReminderDelivery(Box<OwnedReminderToken>),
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

/// A commit whose outcome Bombay could not establish (Law 2: never reported
/// as proven non-execution).
#[derive(Debug)]
pub enum Uncertainty<StoreError> {
    /// The store returned an error after the write was submitted.
    Store(AppendError<StoreError>),
    /// The job that submitted the write panicked or was lost.
    Interrupted(InterruptedBy),
}

/// Why an [`EntityRef`] call did not return a decision.
#[derive(thiserror::Error)]
pub enum EntityError<Backend, A, Codec, Authority>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    /// No caller identity could be allocated; nothing was sent.
    #[error("no caller identity could be allocated")]
    Allocation(#[source] ExternalActorError),
    /// The Entity directory refused admission; the command did not run.
    #[error("the Entity refused admission: {0:?}")]
    Refused(Refusal),
    /// The directory's activation identities are exhausted; nothing ran.
    #[error("activation identities are exhausted")]
    ActivationIdsExhausted,
    /// The directory's dispatch identities are exhausted; nothing ran.
    #[error("dispatch identities are exhausted")]
    DispatchIdsExhausted,
    /// The Entity retired with the call unread; the command did not run.
    #[error("the Entity discarded the call before running it")]
    Declined,
    /// The Entity was already running a command; this one did not run.
    #[error("the Entity was busy; the command did not run")]
    Busy,
    /// The job stopped before it submitted any write.
    #[error("the job stopped before submitting the command")]
    Interrupted(InterruptedBy),
    /// The write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover`]: pass `command` and `&[]` when the
    /// call came from [`EntityRef::handle`], or the canonical payload passed
    /// to [`EntityRef::handle_with_id`]. When the call came from
    /// [`EntityRef::handle_with_outbox`] or [`EntityRef::handle_with_id_and_outbox`],
    /// resolve with [`EntityRef::recover_with_outbox`]. When the call came from
    /// [`EntityRef::handle_with_reminders`] or [`EntityRef::handle_with_id_and_reminders`],
    /// resolve with [`EntityRef::recover_with_reminders`].
    #[error("command `{command:?}` may or may not have committed")]
    Uncertain {
        /// The identity under which the write was submitted.
        command: OrdinaryCommandId,
        /// Why the outcome could not be observed.
        cause: Uncertainty<Backend::Error>,
    },
    /// An inbound outbox delivery write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover_outbox_delivery`].
    #[error("outbox delivery `{token:?}` may or may not have committed")]
    UncertainDelivery {
        /// The delivery token under which the recipient write was submitted.
        token: Box<OwnedDeliveryToken>,
        /// Why the outcome could not be observed.
        cause: Uncertainty<Backend::Error>,
    },
    /// A claimed reminder arrived on a cold or passivated Entity whose stream still holds `observed`.
    ///
    /// Call [`EntityRef::activate`] to rehydrate the Entity and adopt/deliver at the active epoch.
    #[error("entity writer is not active (stream holds epoch {observed:?})")]
    WriterNotActive {
        /// The hosting epoch currently held on the stream.
        observed: HostingEpoch,
    },
    /// A reminder delivery or recovery was refused by Layer 2a authority, claim, or scope checks.
    #[error("reminder delivery refused: {0:?}")]
    ReminderRefused(ReminderRefusal),
    /// A claimed reminder delivery write was submitted and its outcome is unknown.
    ///
    /// Resolve with [`EntityRef::recover_reminder_delivery`].
    #[error("reminder delivery `{token:?}` may or may not have committed")]
    UncertainReminder {
        /// The reminder occurrence token under which the delivery write was submitted.
        token: Box<OwnedReminderToken>,
        /// Why the outcome could not be observed.
        cause: Uncertainty<Backend::Error>,
    },
    /// The store committed the command with a receipt that did not match the prepared write.
    #[error("the store committed the command with a mismatched receipt: {mismatch:?}")]
    ReceiptMismatch {
        /// The committed decision.
        accepted: Accepted<A::State>,
        /// How the receipt differed from the prepared write.
        mismatch: super::ReceiptMismatch,
    },
    /// A freshly issued identity was already recorded.
    #[error("an earlier command holds this command identity")]
    Duplicate(Recorded),
    /// The command identity could not be issued.
    #[error("the command identity could not be issued: {0:?}")]
    Issue(IssueError<Backend::Error>),
    /// The command window could not be advanced.
    #[error("the command window could not be advanced: {0:?}")]
    Advance(AdvanceError<Backend::Error>),
    /// The guarded inbox stopped the command with typed evidence.
    #[error("the store stopped the command with typed evidence")]
    Store(Box<ResolutionOf<Backend, A, Codec, Authority>>),
    /// The store family was fail-closed poisoned by a fatal durability fault (`B5`).
    #[error("the store family was fail-closed poisoned by a fatal durability fault")]
    StorePoisoned,
}

impl<Backend, A, Codec, Authority> fmt::Debug for EntityError<Backend, A, Codec, Authority>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation(cause) => formatter.debug_tuple("Allocation").field(cause).finish(),
            Self::Refused(refusal) => formatter.debug_tuple("Refused").field(refusal).finish(),
            Self::ActivationIdsExhausted => formatter.write_str("ActivationIdsExhausted"),
            Self::DispatchIdsExhausted => formatter.write_str("DispatchIdsExhausted"),
            Self::Declined => formatter.write_str("Declined"),
            Self::Busy => formatter.write_str("Busy"),
            Self::Interrupted(cause) => formatter.debug_tuple("Interrupted").field(cause).finish(),
            Self::Uncertain { command, cause } => formatter
                .debug_struct("Uncertain")
                .field("command", command)
                .field("cause", cause)
                .finish(),
            Self::UncertainDelivery { token, cause } => formatter
                .debug_struct("UncertainDelivery")
                .field("token", token)
                .field("cause", cause)
                .finish(),
            Self::WriterNotActive { observed } => formatter
                .debug_struct("WriterNotActive")
                .field("observed", observed)
                .finish(),
            Self::ReminderRefused(refusal) => formatter
                .debug_tuple("ReminderRefused")
                .field(refusal)
                .finish(),
            Self::UncertainReminder { token, cause } => formatter
                .debug_struct("UncertainReminder")
                .field("token", token)
                .field("cause", cause)
                .finish(),
            Self::ReceiptMismatch { accepted, mismatch } => formatter
                .debug_struct("ReceiptMismatch")
                .field("accepted", &accepted.kind())
                .field("mismatch", mismatch)
                .finish(),
            Self::Duplicate(recorded) => {
                formatter.debug_tuple("Duplicate").field(recorded).finish()
            }
            Self::Issue(cause) => formatter.debug_tuple("Issue").field(cause).finish(),
            Self::Advance(cause) => formatter.debug_tuple("Advance").field(cause).finish(),
            Self::Store(resolution) => {
                let reason = match resolution.as_ref() {
                    Resolution::Committed { .. } => "Committed",
                    Resolution::Rejected(_) => "Rejected",
                    Resolution::Current(_) => "Current",
                    Resolution::HostingEpoch(_) => "HostingEpoch",
                    Resolution::Activated(_) => "Activated",
                    Resolution::WriterNotActive { .. } => "WriterNotActive",
                    Resolution::ReminderRefused(_) => "ReminderRefused",
                    Resolution::ReminderStore(_) => "ReminderStore",
                    Resolution::Recovered(_) => "Recovered",
                    Resolution::Missing => "Missing",
                    Resolution::Advance(_) => "Advance",
                    Resolution::Retention(_) => "Retention",
                    Resolution::Unreadable(_) => "Unreadable",
                    Resolution::Read(_) => "Read",
                    Resolution::Policy { .. } => "Policy",
                    Resolution::PolicyChanged { .. } => "PolicyChanged",
                    Resolution::Inbox(_) => "Inbox",
                    Resolution::Authority(_) => "Authority",
                    Resolution::Conflict { .. } => "Conflict",
                    Resolution::Regressed { .. } => "Regressed",
                    Resolution::ReplayRead { .. } => "ReplayRead",
                    Resolution::Quarantined(_) => "Quarantined",
                    Resolution::Prepare(_) => "Prepare",
                    Resolution::Uncertain(_) => "Uncertain",
                    Resolution::StorePoisoned => "StorePoisoned",
                };
                formatter.debug_tuple("Store").field(&reason).finish()
            }
            Self::StorePoisoned => formatter.write_str("StorePoisoned"),
        }
    }
}

type Failed<Backend, A, Codec, Authority> = EntityError<Backend, A, Codec, Authority>;

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap> EntityRef<A, Backend, Codec, Authority, Snap>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(crate) fn new(
        family: Entities<Hosting<Backend, A, Codec, Authority, Snap>>,
        port: Mnesis<Backend, A, Codec, Authority, Snap>,
        id: EntityId<IdOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            slot: family.entity(id.get().clone()),
            family,
            port,
            id,
            allocations,
        }
    }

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
    ) -> Result<Decision<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let id = self.issue_command_id().await?;
        match self.handle_with_id::<Cmd, EXTRA>(id, &[], command).await? {
            Handled::Decided(decision) => Ok(decision),
            Handled::Recorded(recorded) => Err(EntityError::Duplicate(recorded)),
        }
    }

    /// Run one command and atomically persist `drafts` as outbox intents on the same stream
    /// commit (`OUT-01`).
    ///
    /// Passing an empty `drafts` slice behaves identically to [`handle`](Self::handle).
    /// `drafts` is borrowed so the caller retains it intact for [`recover_with_outbox`](Self::recover_with_outbox)
    /// if the commit returns [`EntityError::Uncertain`].
    ///
    /// # Errors
    /// As [`handle`](Self::handle), plus [`PrepareError::OutboxRequiresEvents`](super::PrepareError::OutboxRequiresEvents)
    /// if the aggregate accepts a `NoOp` while `drafts` is non-empty.
    pub async fn handle_with_outbox<Cmd, const EXTRA: usize>(
        &self,
        command: Cmd,
        drafts: &[OutboxDraft],
    ) -> Result<Decision<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let id = self.issue_command_id().await?;
        match self
            .handle_with_id_and_outbox::<Cmd, EXTRA>(id, &[], command, drafts)
            .await?
        {
            Handled::Decided(decision) => Ok(decision),
            Handled::Recorded(recorded) => Err(EntityError::Duplicate(recorded)),
        }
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
    ) -> Result<Handled<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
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
    ) -> Result<Handled<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let offer = CommandOffer::with_outbox(command_id, payload, drafts);
        let request = DurableRequest::Execute {
            offer,
            command: Box::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::Ordinary(command_id);
        match self.request(request, Some(submitted)).await? {
            Resolution::Committed {
                answer,
                receipt_check: Ok(()),
            } => Ok(Handled::Decided(answer.accepted.into_decision())),
            Resolution::Committed {
                answer,
                receipt_check: Err(mismatch),
            } => Err(EntityError::ReceiptMismatch {
                accepted: answer.accepted,
                mismatch,
            }),
            Resolution::Rejected(rejection) => Ok(Handled::Decided(Decision::Rejected(rejection))),
            Resolution::Recovered(answer) => Ok(Handled::Recorded(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            other => Err(Self::stopped(
                other,
                Some(SubmittedIdentity::Ordinary(command_id)),
            )),
        }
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
    ) -> Result<Option<Recorded>, Failed<Backend, A, Codec, Authority>> {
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
    ) -> Result<Option<Recorded>, Failed<Backend, A, Codec, Authority>> {
        let offer = CommandOffer::with_outbox(command_id, payload, drafts);
        match self.request(DurableRequest::Recover(offer), None).await? {
            Resolution::Recovered(answer) => Ok(Some(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            Resolution::Missing => Ok(None),
            other => Err(Self::stopped(other, None)),
        }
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
    ) -> Result<Handled<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let token = delivery.token.clone();
        let offer = CommandOffer::outbox_delivery(token.clone(), delivery.payload);
        let request = DurableRequest::Execute {
            offer,
            command: Box::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::OutboxDelivery(Box::new(token.clone()));
        match self.request(request, Some(submitted)).await? {
            Resolution::Committed {
                answer,
                receipt_check: Ok(()),
            } => Ok(Handled::Decided(answer.accepted.into_decision())),
            Resolution::Committed {
                answer,
                receipt_check: Err(mismatch),
            } => Err(EntityError::ReceiptMismatch {
                accepted: answer.accepted,
                mismatch,
            }),
            Resolution::Rejected(rejection) => Ok(Handled::Decided(Decision::Rejected(rejection))),
            Resolution::Recovered(answer) => Ok(Handled::Recorded(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            other => Err(Self::stopped(
                other,
                Some(SubmittedIdentity::OutboxDelivery(Box::new(token))),
            )),
        }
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
    ) -> Result<Option<Recorded>, Failed<Backend, A, Codec, Authority>> {
        let offer = CommandOffer::outbox_delivery(delivery.token.clone(), delivery.payload);
        match self.request(DurableRequest::Recover(offer), None).await? {
            Resolution::Recovered(answer) => Ok(Some(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            Resolution::Missing => Ok(None),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// Derive the exact [`OwnedStreamScope`] matching this Entity's native `StreamKey`
    /// for use with [`MnesisOutbox`](super::MnesisOutbox) and `OutboxRelay`.
    pub fn outbox_scope(&self) -> OwnedStreamScope {
        self.port.outbox_scope(&self.id)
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
    /// As [`handle`](Self::handle), plus [`PrepareError::ReminderRequiresEvents`](super::PrepareError::ReminderRequiresEvents)
    /// if the aggregate accepts a `NoOp` while `drafts` is non-empty.
    pub async fn handle_with_reminders<Cmd, const EXTRA: usize>(
        &self,
        command: Cmd,
        drafts: &[ReminderDraft],
    ) -> Result<Decision<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let id = self.issue_command_id().await?;
        match self
            .handle_with_id_and_reminders::<Cmd, EXTRA>(id, &[], command, drafts)
            .await?
        {
            Handled::Decided(decision) => Ok(decision),
            Handled::Recorded(recorded) => Err(EntityError::Duplicate(recorded)),
        }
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
    ) -> Result<Handled<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let offer = CommandOffer::with_reminders(command_id, payload, drafts);
        let request = DurableRequest::Execute {
            offer,
            command: Box::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::Ordinary(command_id);
        match self.request(request, Some(submitted)).await? {
            Resolution::Committed {
                answer,
                receipt_check: Ok(()),
            } => Ok(Handled::Decided(answer.accepted.into_decision())),
            Resolution::Committed {
                answer,
                receipt_check: Err(mismatch),
            } => Err(EntityError::ReceiptMismatch {
                accepted: answer.accepted,
                mismatch,
            }),
            Resolution::Rejected(rejection) => Ok(Handled::Decided(Decision::Rejected(rejection))),
            Resolution::Recovered(answer) => Ok(Handled::Recorded(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            other => Err(Self::stopped(
                other,
                Some(SubmittedIdentity::Ordinary(command_id)),
            )),
        }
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
    ) -> Result<Option<Recorded>, Failed<Backend, A, Codec, Authority>> {
        let offer = CommandOffer::with_reminders(command_id, payload, drafts);
        match self.request(DurableRequest::Recover(offer), None).await? {
            Resolution::Recovered(answer) => Ok(Some(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            Resolution::Missing => Ok(None),
            other => Err(Self::stopped(other, None)),
        }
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
    pub async fn activate(&self) -> Result<HostingEpoch, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::Activate, None).await? {
            Resolution::Activated(epoch) => Ok(epoch),
            other => Err(Self::stopped(other, None)),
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
    ) -> Result<Handled<A::State, A::Error>, Failed<Backend, A, Codec, Authority>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        if dispatch.scope() != &self.port.outbox_scope(&self.id) {
            return Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        }
        let token = dispatch.token().clone();
        let request = DurableRequest::DeliverReminder {
            dispatch: Box::new(dispatch.clone()),
            command: Box::new(Typed::<Cmd, EXTRA>(command)),
        };
        let submitted = SubmittedIdentity::ReminderDelivery(Box::new(token.clone()));
        match self.request(request, Some(submitted)).await? {
            Resolution::Committed {
                answer,
                receipt_check: Ok(()),
            } => Ok(Handled::Decided(answer.accepted.into_decision())),
            Resolution::Committed {
                answer,
                receipt_check: Err(mismatch),
            } => Err(EntityError::ReceiptMismatch {
                accepted: answer.accepted,
                mismatch,
            }),
            Resolution::Rejected(rejection) => Ok(Handled::Decided(Decision::Rejected(rejection))),
            Resolution::Recovered(answer) => Ok(Handled::Recorded(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            other => Err(Self::stopped(
                other,
                Some(SubmittedIdentity::ReminderDelivery(Box::new(token))),
            )),
        }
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
    ) -> Result<Option<Recorded>, Failed<Backend, A, Codec, Authority>> {
        if token.key().scope() != &self.port.outbox_scope(&self.id) {
            return Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        }
        let offer = CommandOffer::reminder_delivery(token.clone(), original);
        match self.request(DurableRequest::Recover(offer), None).await? {
            Resolution::Recovered(answer) => Ok(Some(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            Resolution::Missing => Ok(None),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// Derive the exact [`OwnedStreamScope`] matching this Entity's native `StreamKey`
    /// for use with [`MnesisReminders`](super::MnesisReminders) and `ReminderDispatcher`.
    pub fn reminder_scope(&self) -> OwnedStreamScope {
        self.port.outbox_scope(&self.id)
    }

    /// Return the [`HostingEpoch`] currently held by this Entity's active writer, or `None`
    /// if cold or passivated. Never writes and never acquires a new epoch.
    ///
    /// # Errors
    /// Returns the directory/actor call refusal if the Entity cannot be queried.
    pub async fn hosting_epoch(
        &self,
    ) -> Result<Option<HostingEpoch>, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::HostingEpoch, None).await? {
            Resolution::HostingEpoch(epoch) => Ok(epoch),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// The Entity's current state, read under its loaded writer's fence or
    /// replayed privately when cold. Never writes.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn state(&self) -> Result<A::State, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::Read, None).await? {
            Resolution::Current(state) => Ok(state),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// Issue a fresh command identity, opening the first command window of a
    /// pristine stream.
    ///
    /// # Errors
    /// Returns the issuance or window failure.
    pub async fn issue_command_id(
        &self,
    ) -> Result<OrdinaryCommandId, Failed<Backend, A, Codec, Authority>> {
        if self.port.is_poisoned() {
            return Err(EntityError::StorePoisoned);
        }
        match self.port.issue(&self.id).await {
            Err(IssueError::Policy(PolicyError::Missing)) => {}
            issued => return issued.map_err(EntityError::Issue),
        }
        self.port
            .open_initial(&self.id, FIRST)
            .await
            .map_err(EntityError::Advance)?;
        self.port.issue(&self.id).await.map_err(EntityError::Issue)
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
    ) -> Result<(), Failed<Backend, A, Codec, Authority>> {
        if self.port.is_poisoned() {
            return Err(EntityError::StorePoisoned);
        }
        self.port
            .advance(&self.id, issued, expired)
            .await
            .map(drop)
            .map_err(EntityError::Advance)
    }

    /// Retire this Entity's actor once it is idle; its next call activates a
    /// fresh actor that rehydrates from the store.
    #[must_use]
    pub fn passivate(&self) -> Passivation {
        self.family.passivate(self.id.get())
    }

    /// Retire this Entity's actor now and wait until it has retired.
    ///
    /// # Errors
    /// Returns the directory's retirement refusal.
    pub async fn retire(&self) -> Result<RetirementMode, EntityRetirementError> {
        self.family.retire_entity(self.id.get()).await
    }

    fn stopped(
        resolution: ResolutionOf<Backend, A, Codec, Authority>,
        command: Option<SubmittedIdentity>,
    ) -> Failed<Backend, A, Codec, Authority> {
        match (resolution, command) {
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::Ordinary(command))) => {
                EntityError::Uncertain {
                    command,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::OutboxDelivery(token))) => {
                EntityError::UncertainDelivery {
                    token,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::ReminderDelivery(token))) => {
                EntityError::UncertainReminder {
                    token,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::WriterNotActive { observed }, _) => {
                EntityError::WriterNotActive { observed }
            }
            (Resolution::ReminderRefused(refusal), _) => EntityError::ReminderRefused(refusal),
            (Resolution::Advance(cause), _) => EntityError::Advance(cause),
            (Resolution::StorePoisoned, _) => EntityError::StorePoisoned,
            (other, _) => EntityError::Store(Box::new(other)),
        }
    }

    async fn request(
        &self,
        request: DurableRequest<A>,
        command: Option<SubmittedIdentity>,
    ) -> Result<ResolutionOf<Backend, A, Codec, Authority>, Failed<Backend, A, Codec, Authority>>
    {
        let answer = call_target(&self.allocations, &self.slot, |reply| {
            DurableCall::new(request, reply)
        })
        .await;
        match answer {
            Ok(Answer::Outcome(resolution)) => Ok(resolution),
            Ok(Answer::Busy(_)) => Err(EntityError::Busy),
            Ok(Answer::Interrupted(Interruption::BeforeSubmission(cause))) => {
                Err(EntityError::Interrupted(cause))
            }
            Ok(Answer::Interrupted(Interruption::Uncertain(cause))) => Err(match command {
                Some(SubmittedIdentity::Ordinary(command)) => EntityError::Uncertain {
                    command,
                    cause: Uncertainty::Interrupted(cause),
                },
                Some(SubmittedIdentity::OutboxDelivery(token)) => EntityError::UncertainDelivery {
                    token,
                    cause: Uncertainty::Interrupted(cause),
                },
                Some(SubmittedIdentity::ReminderDelivery(token)) => {
                    EntityError::UncertainReminder {
                        token,
                        cause: Uncertainty::Interrupted(cause),
                    }
                }
                None => EntityError::Interrupted(cause),
            }),
            Err(CallError::Refused(ApplicationCallRefusal::Allocation { cause, .. })) => {
                Err(EntityError::Allocation(cause))
            }
            Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) => {
                Err(match refusal {
                    AdmissionFailure::Refused { reason, .. } => EntityError::Refused(reason),
                    AdmissionFailure::ActivationIdsExhausted(_) => {
                        EntityError::ActivationIdsExhausted
                    }
                    AdmissionFailure::DispatchIdsExhausted(_) => EntityError::DispatchIdsExhausted,
                })
            }
            Err(CallError::Declined) => Err(EntityError::Declined),
            Err(CallError::Uncertain(never)) => match never {},
        }
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap> fmt::Debug
    for EntityRef<A, Backend, Codec, Authority, Snap>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EntityRef")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
