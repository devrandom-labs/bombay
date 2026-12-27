//! The aggregate family port: one hosted aggregate, with its store types erased.
//!
//! [`FamilyHandle`] is the single dynamic boundary between a public
//! [`Entities<A>`](super::Entities) or [`EntityRef<A>`](super::EntityRef) and the statically
//! typed [`Mnesis`] engine behind it.

use core::future::Future;
use core::pin::Pin;
use std::sync::Arc;

use mnesis::{Aggregate, EventOf};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::PolicyInbox;

use crate::address::ApplicationAddresses;
use crate::entity::durable::{Answer, DurableCall, DurableEntity, Interruption};
use crate::entity::{
    AdmissionFailure, Entities, EntityId, EntityRetirementError, Passivation, RetirementMode,
};
use crate::interface::call_target;
use crate::local::reply::{ApplicationCallRefusal, CallError};
use crate::ports::outbox::OutboxDraft;
use crate::ports::placement::{QuiescedImage, SourceFreeze};
use crate::ports::reminder::ReminderDraft;

use super::aggregate::{EntityError, Handled, Recorded, SubmittedIdentity};
use super::migration::{MigrationSupport, QuiesceError};
use super::mnesis_port::{FIRST_GENERATION, IdOf, Mnesis};
use super::outbox::OutboxStreamAddressing;
use super::placement::Assignments;
use super::reminder::SharedScopeCache;
use super::replay::SnapshotPolicy;
use super::{
    CommandGeneration, CommandOffer, Decide, DecideError, DecidedTurn, Decision, DurableRequest,
    EventCodec, Hosted, IssueError, OrdinaryCommandId, PolicyError, Resolution,
};

/// One typed command of aggregate `A`, erased so the per-ID actor accepts any of them.
pub(crate) struct ErasedCommand<A: Aggregate>(Box<dyn Decide<A>>);

impl<A: Aggregate> ErasedCommand<A> {
    pub(crate) fn new(command: impl Decide<A> + 'static) -> Self {
        Self(Box::new(command))
    }

    pub(super) fn decide(
        self,
        state: &A::State,
    ) -> Result<Option<DecidedTurn<EventOf<A>>>, DecideError<A::Error>> {
        self.0.decide(state)
    }
}

/// Attachment shape for a freshly-issued command executed inside one boxed future.
pub(crate) enum FreshOfferKind<'a> {
    Empty,
    Outbox(&'a [OutboxDraft]),
    Reminders(&'a [ReminderDraft]),
}

impl FreshOfferKind<'_> {
    fn into_offer(self, id: OrdinaryCommandId) -> CommandOffer {
        match self {
            Self::Empty => CommandOffer::new(id, Bytes::new()),
            Self::Outbox(drafts) => CommandOffer::with_outbox(id, &[], drafts),
            Self::Reminders(drafts) => CommandOffer::with_reminders(id, &[], drafts),
        }
    }
}

/// The boxed answer of one erased family operation.
pub(crate) type FamilyFuture<'a, Output> = Pin<Box<dyn Future<Output = Output> + Send + 'a>>;
pub(crate) type HandledAnswer<A> =
    Result<Handled<<A as Aggregate>::State, <A as Aggregate>::Error>, EntityError<A>>;
pub(crate) type DecidedAnswer<A> =
    Result<Decision<<A as Aggregate>::State, <A as Aggregate>::Error>, EntityError<A>>;

/// Every operation a public aggregate handle needs from its installed family.
pub(crate) trait EntityFamilyDispatch<A: Hosted>: Send + Sync + 'static {
    /// How this family maps an Entity ID onto its native stream.
    fn addressing(&self) -> &OutboxStreamAddressing;

    /// The scope cache every reminder reader of this family shares.
    fn reminder_scope_cache(&self) -> &SharedScopeCache;

    /// Run a read/recover/activate `request` in the actor of `id`.
    fn call<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        request: DurableRequest<A>,
    ) -> FamilyFuture<'a, Result<Resolution<A>, EntityError<A>>>;

    /// Submit a write `request` under `submitted` without cloning `submitted` on the happy path.
    fn submit<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        request: DurableRequest<A>,
        submitted: SubmittedIdentity,
    ) -> FamilyFuture<'a, HandledAnswer<A>>;

    /// Issue a fresh command ID and execute `offer_kind` + `command` inside one boxed future.
    fn execute_fresh<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        command: ErasedCommand<A>,
        offer_kind: FreshOfferKind<'a>,
    ) -> FamilyFuture<'a, DecidedAnswer<A>>;

    /// Issue a command identity, opening the first command window of a pristine stream.
    fn issue_command_id<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
    ) -> FamilyFuture<'a, Result<OrdinaryCommandId, EntityError<A>>>;

    fn advance_window<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        issued: CommandGeneration,
        expired: Option<CommandGeneration>,
    ) -> FamilyFuture<'a, Result<(), EntityError<A>>>;

    fn quiesce<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        freeze: &'a SourceFreeze,
    ) -> FamilyFuture<'a, Result<QuiescedImage, QuiesceError>>;

    fn passivate(&self, id: &A::Id) -> Passivation;

    fn retire<'a>(
        &'a self,
        id: &'a A::Id,
    ) -> FamilyFuture<'a, Result<RetirementMode, EntityRetirementError>>;

    fn retire_any_except<'a>(&'a self, keep: &'a A::Id) -> FamilyFuture<'a, bool>;
}

/// Shared authority over the installed family of aggregate `A`.
pub(crate) struct FamilyHandle<A: Hosted>(Arc<dyn EntityFamilyDispatch<A>>);

impl<A: Hosted> FamilyHandle<A> {
    pub(crate) fn new(family: impl EntityFamilyDispatch<A>) -> Self {
        Self(Arc::new(family))
    }

    pub(crate) fn dispatch(&self) -> &dyn EntityFamilyDispatch<A> {
        self.0.as_ref()
    }
}

impl<A: Hosted> Clone for FamilyHandle<A> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

/// The per-ID actors of a family whose commands [`Mnesis`] writes.
type MnesisEntities<Backend, A, Codec, Authority, Snap, Mig> =
    Entities<DurableEntity<Mnesis<Backend, A, Codec, Authority, Snap, Mig>>>;

/// The installed Entity family of aggregate `A` and the engine that writes its store.
pub(crate) struct HostedFamily<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: MigrationSupport<Authority>,
{
    pub(super) entities: MnesisEntities<Backend, A, Codec, Authority, Snap, Mig>,
    pub(super) port: Mnesis<Backend, A, Codec, Authority, Snap, Mig>,
    allocations: ApplicationAddresses,
    addressing: OutboxStreamAddressing,
}

impl<Backend, A, Codec, Authority, Snap, Mig> HostedFamily<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: MigrationSupport<Authority>,
{
    pub(crate) fn new(
        entities: MnesisEntities<Backend, A, Codec, Authority, Snap, Mig>,
        port: Mnesis<Backend, A, Codec, Authority, Snap, Mig>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            entities,
            addressing: port.outbox_addressing(),
            port,
            allocations,
        }
    }

    async fn issue_id_inner(
        &self,
        id: &EntityId<IdOf<A>>,
    ) -> Result<OrdinaryCommandId, EntityError<A>> {
        if self.port.is_poisoned() {
            return Err(EntityError::StorePoisoned);
        }
        match self.port.issue(id).await {
            Err(IssueError::Policy(PolicyError::Missing)) => {}
            issued => return issued.map_err(EntityError::Issue),
        }
        self.port
            .open_initial(id, FIRST_GENERATION)
            .await
            .map_err(EntityError::Advance)?;
        self.port.issue(id).await.map_err(EntityError::Issue)
    }

    async fn call_inner(
        &self,
        id: &EntityId<IdOf<A>>,
        request: DurableRequest<A>,
        submitted: Option<SubmittedIdentity>,
    ) -> Result<(Resolution<A>, Option<SubmittedIdentity>), EntityError<A>> {
        let entity = self.entities.entity(id.get().clone());
        let answer = call_target(&self.allocations, &entity, |reply| {
            DurableCall::new(request, reply)
        })
        .await;
        match answer {
            Ok(Answer::Outcome(resolution)) => Ok((resolution, submitted)),
            Ok(Answer::Busy(_)) => Err(EntityError::Busy),
            Ok(Answer::Interrupted(Interruption::BeforeSubmission(cause))) => {
                Err(EntityError::Interrupted(cause))
            }
            Ok(Answer::Interrupted(Interruption::Uncertain(cause))) => {
                Err(EntityError::lost(cause, submitted))
            }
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

    async fn submit_inner(
        &self,
        id: &EntityId<IdOf<A>>,
        request: DurableRequest<A>,
        submitted: SubmittedIdentity,
    ) -> Result<Handled<A::State, A::Error>, EntityError<A>> {
        let (resolution, retained) = self.call_inner(id, request, Some(submitted)).await?;
        match resolution {
            Resolution::Committed {
                accepted,
                receipt_check: Ok(()),
                ..
            } => Ok(Handled::Decided(accepted.into_decision())),
            Resolution::Committed {
                accepted,
                receipt_check: Err(mismatch),
                ..
            } => Err(EntityError::ReceiptMismatch {
                accepted: Box::new(accepted),
                mismatch,
            }),
            Resolution::Rejected(rejection) => Ok(Handled::Decided(Decision::Rejected(rejection))),
            Resolution::Recovered { accepted, version } => {
                Ok(Handled::Recorded(Recorded { accepted, version }))
            }
            other => Err(EntityError::stopped(other, retained)),
        }
    }
}

impl<Backend, A, Codec, Authority, Snap, Mig> EntityFamilyDispatch<A>
    for HostedFamily<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: MigrationSupport<Authority>,
{
    fn addressing(&self) -> &OutboxStreamAddressing {
        &self.addressing
    }

    fn reminder_scope_cache(&self) -> &SharedScopeCache {
        self.port.reminder_scope_cache()
    }

    fn call<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        request: DurableRequest<A>,
    ) -> FamilyFuture<'a, Result<Resolution<A>, EntityError<A>>> {
        Box::pin(async move {
            let (resolution, _) = self.call_inner(id, request, None).await?;
            Ok(resolution)
        })
    }

    fn submit<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        request: DurableRequest<A>,
        submitted: SubmittedIdentity,
    ) -> FamilyFuture<'a, HandledAnswer<A>> {
        Box::pin(self.submit_inner(id, request, submitted))
    }

    fn execute_fresh<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        command: ErasedCommand<A>,
        offer_kind: FreshOfferKind<'a>,
    ) -> FamilyFuture<'a, DecidedAnswer<A>> {
        Box::pin(async move {
            let command_id = self.issue_id_inner(id).await?;
            let offer = offer_kind.into_offer(command_id);
            let request = DurableRequest::Execute { offer, command };
            match self
                .submit_inner(id, request, SubmittedIdentity::Ordinary(command_id))
                .await?
            {
                Handled::Decided(decision) => Ok(decision),
                Handled::Recorded(recorded) => Err(EntityError::Duplicate(recorded)),
            }
        })
    }

    fn issue_command_id<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
    ) -> FamilyFuture<'a, Result<OrdinaryCommandId, EntityError<A>>> {
        Box::pin(self.issue_id_inner(id))
    }

    fn advance_window<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        issued: CommandGeneration,
        expired: Option<CommandGeneration>,
    ) -> FamilyFuture<'a, Result<(), EntityError<A>>> {
        Box::pin(async move {
            if self.port.is_poisoned() {
                return Err(EntityError::StorePoisoned);
            }
            self.port
                .advance(id, issued, expired)
                .await
                .map(drop)
                .map_err(EntityError::Advance)
        })
    }

    fn quiesce<'a>(
        &'a self,
        id: &'a EntityId<IdOf<A>>,
        freeze: &'a SourceFreeze,
    ) -> FamilyFuture<'a, Result<QuiescedImage, QuiesceError>> {
        Box::pin(Mig::quiesce(self, id, freeze))
    }

    fn passivate(&self, id: &A::Id) -> Passivation {
        self.entities.passivate(id)
    }

    fn retire<'a>(
        &'a self,
        id: &'a A::Id,
    ) -> FamilyFuture<'a, Result<RetirementMode, EntityRetirementError>> {
        Box::pin(self.entities.retire_entity(id))
    }

    fn retire_any_except<'a>(&'a self, keep: &'a A::Id) -> FamilyFuture<'a, bool> {
        Box::pin(self.entities.retire_any_except(keep))
    }
}
