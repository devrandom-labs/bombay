//! Commands, recovery and lifecycle of a writable aggregate Entity reference.

use mnesis::{Handle, Version};
use mnesis_store::bytes::Bytes;

use crate::entity::{EntityRetirementError, Passivation, RetirementMode};
use crate::ports::job::{JobDelivery, JobOrigin, JobReach};

use super::super::family_port::ErasedCommand;
use super::super::job::receipt::JobReceiptKey;
use super::super::saga::reaction::ReactionOrigin;
use super::super::{
    Accepted, CommandGeneration, CommandOffer, Decision, DurableRequest, Hosted, HostingEpoch,
    OrdinaryCommandId, Resolution, Typed,
};
use super::{EntityError, EntityRef, ReadWrite, SubmittedIdentity};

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
            .execute_fresh(&self.id, ErasedCommand::new(Typed::<Cmd, EXTRA>(command)))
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
        let request = DurableRequest::Execute {
            offer: CommandOffer::new(command_id, Bytes::copy_from_slice(payload)),
            command: ErasedCommand::new(Typed::<Cmd, EXTRA>(command)),
        };
        self.submit(request, SubmittedIdentity::Ordinary(command_id))
            .await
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
        let offer = CommandOffer::new(command_id, Bytes::copy_from_slice(payload));
        self.recorded(offer).await
    }

    /// Apply a job to this Entity at most once, deduplicated by the job and its occurrence.
    ///
    /// A job this Entity's own events created is applied only while its queue still runs it at
    /// this occurrence: a later command may have cancelled or replaced it. That check can hold
    /// the Entity for up to 1.7 s while the queue catches up with the Entity's latest events.
    ///
    /// # Errors
    /// Returns [`EntityError::UncertainJob`] when the write was submitted and its outcome is
    /// unknown, [`Resolution::JobRefused`] inside [`EntityError::Store`] when the job must not be
    /// applied now ([`JobRefusal::outcome`](crate::durable::JobRefusal::outcome) says what the
    /// worker reports), and the exact refusal otherwise.
    pub async fn handle_job<Cmd, const EXTRA: usize>(
        &self,
        delivery: &JobDelivery,
        command: Cmd,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>>
    where
        A: Handle<Cmd, EXTRA>,
        Cmd: Send + 'static,
    {
        let offer = CommandOffer::job_delivery(delivery);
        let command = ErasedCommand::new(Typed::<Cmd, EXTRA>(command));
        let request = if self.set_for_itself(delivery) {
            DurableRequest::ExecuteOwnJob {
                queue: delivery.queue().clone(),
                offer,
                command,
            }
        } else {
            DurableRequest::Execute { offer, command }
        };
        let submitted = SubmittedIdentity::JobDelivery(JobReceiptKey::of(delivery));
        self.submit(request, submitted).await
    }

    /// Read back the recorded answer of an earlier job delivery without running it.
    ///
    /// Returns `None` when no record was seen. Never writes to a pristine stream.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn recover_job(
        &self,
        delivery: &JobDelivery,
    ) -> Result<Option<Recorded>, EntityError<A>> {
        self.recorded(CommandOffer::job_delivery(delivery)).await
    }

    fn set_for_itself(&self, delivery: &JobDelivery) -> bool {
        match (delivery.reach(), delivery.origin()) {
            (JobReach::SameStore, JobOrigin::Event(origin)) => {
                let own = self
                    .family
                    .dispatch()
                    .addressing()
                    .stream_key_for_entity_id(self.id.get().as_ref());
                own.as_bytes() == origin.stream()
            }
            (JobReach::SameStore | JobReach::OtherStore, _) => false,
        }
    }

    /// Ensure this Entity holds an active writer claim and hydrated aggregate root, returning its
    /// authoritative [`HostingEpoch`].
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
