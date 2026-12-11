//! The typed handle of one hosted aggregate Entity.

use core::convert::Infallible;
use core::fmt;
use core::num::NonZeroU64;

use mnesis::{Handle, Version};
use mnesis_store::bytes::Bytes;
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

use super::mnesis_port::{IdOf, Mnesis, ResolutionOf};
use super::placement::Assignments;
use super::{
    Accepted, AdvanceError, CommandGeneration, CommandOffer, Decision, DurableRequest, EventCodec,
    Hosted, IssueError, OrdinaryCommandId, PolicyError, Resolution, Typed,
};

/// The first command generation a pristine stream opens.
const FIRST: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);

pub(crate) type Hosting<Backend, A, Codec, Authority> =
    DurableEntity<Mnesis<Backend, A, Codec, Authority>>;

/// One aggregate Entity, addressed by its ID.
///
/// Every call runs inside the Entity's single-writer actor: commands to one
/// ID are serialized, commands to different IDs run concurrently. Obtain it
/// from [`RunningApp::entity`](crate::RunningApp::entity).
pub struct EntityRef<A, Backend, Codec = JsonCodec, Authority = Infallible>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    family: Entities<Hosting<Backend, A, Codec, Authority>>,
    slot: Slot<Hosting<Backend, A, Codec, Authority>>,
    port: Mnesis<Backend, A, Codec, Authority>,
    id: EntityId<IdOf<A>>,
    allocations: ApplicationAddresses,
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
    /// to [`EntityRef::handle_with_id`].
    #[error("command `{command:?}` may or may not have committed")]
    Uncertain {
        /// The identity under which the write was submitted.
        command: OrdinaryCommandId,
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
                    Resolution::Recovered(_) => "Recovered",
                    Resolution::Missing => "Missing",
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
                };
                formatter.debug_tuple("Store").field(&reason).finish()
            }
        }
    }
}

type Failed<Backend, A, Codec, Authority> = EntityError<Backend, A, Codec, Authority>;

impl<A, Backend, Codec, Authority> EntityRef<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    pub(crate) fn new(
        family: Entities<Hosting<Backend, A, Codec, Authority>>,
        port: Mnesis<Backend, A, Codec, Authority>,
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
        let request = DurableRequest::Execute {
            offer: CommandOffer::new(command_id, Bytes::copy_from_slice(payload)),
            command: Box::new(Typed::<Cmd, EXTRA>(command)),
        };
        match self.request(request, Some(command_id)).await? {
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
            other => Err(Self::stopped(other, Some(command_id))),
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
        let offer = CommandOffer::new(command_id, Bytes::copy_from_slice(payload));
        match self.request(DurableRequest::Recover(offer), None).await? {
            Resolution::Recovered(answer) => Ok(Some(Recorded {
                accepted: answer.accepted,
                version: answer.receipt.version,
            })),
            Resolution::Missing => Ok(None),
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
        command: Option<OrdinaryCommandId>,
    ) -> Failed<Backend, A, Codec, Authority> {
        match (resolution, command) {
            (Resolution::Uncertain(cause), Some(command)) => EntityError::Uncertain {
                command,
                cause: Uncertainty::Store(cause),
            },
            (other, _) => EntityError::Store(Box::new(other)),
        }
    }

    async fn request(
        &self,
        request: DurableRequest<A>,
        command: Option<OrdinaryCommandId>,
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
                Some(command) => EntityError::Uncertain {
                    command,
                    cause: Uncertainty::Interrupted(cause),
                },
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

impl<A, Backend, Codec, Authority> fmt::Debug for EntityRef<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EntityRef")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
