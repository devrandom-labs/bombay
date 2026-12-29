//! One prepared command: fenced submission, confirmation and typed refusal.

use mnesis::Version;
use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandLookup, CommandReceipt, PolicyRevision};
use mnesis_store::store::RawEventStore;

use super::super::command::record::{self, RecordedLookup};
use super::super::command::{self, PrepareError, PrepareInput};
use super::super::family_port::ErasedCommand;
use super::super::ledger::{self, Fence, Unconfirmed};
use super::super::placement::Assignments;
use super::super::replay::SnapshotPolicy;
use super::super::{CommandOffer, DeduplicationStop, DurableStoreBackend, EventCodec, Hosted};
use super::{
    Cache, Claim, Execution, IdOf, Mnesis, ProgressOf, RecordError, Resolution, Run, RunOf, Writer,
};

const MAX_STALE_POLICY_RETRIES: usize = 4;

/// What the store answered to a submitted command.
type Submitted<Backend> = Result<
    CommandReceipt<<Backend as RawEventStore>::AllPosition>,
    Unconfirmed<<Backend as RawEventStore>::AllPosition>,
>;

struct SubmitFence<'a> {
    claim: &'a mut Claim,
    floor: &'a mut Option<Version>,
    writer_revision: &'a mut PolicyRevision,
}

impl<Backend, A, Codec, Authority, Snap, Mig> Mnesis<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: DurableStoreBackend,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: 'static,
{
    async fn submit_prepared(
        &self,
        fence_state: &mut SubmitFence<'_>,
        prepared: &command::Prepared<'_, A>,
        execution: &mut Execution<'_, '_>,
        progress: &mut ProgressOf<A>,
    ) -> Result<Submitted<Backend>, RunOf<A>> {
        let epoch = fence_state.claim.epoch();
        let expected = prepared.write().expected;
        let mut stale_policy_retries = 0..MAX_STALE_POLICY_RETRIES;
        loop {
            let write = prepared.write();
            let fence = Fence {
                key: execution.offer.key,
                revision: execution.revision,
                epoch,
            };
            progress.submitted();
            let submission =
                ledger::submit(self.family.store.raw(), execution.stream, fence, write).await;
            let Err(Unconfirmed::StalePolicy(point)) = submission else {
                return Ok(submission);
            };
            if execution.offer.command.retention_generation().is_some()
                || stale_policy_retries.next().is_none()
            {
                return Ok(Err(Unconfirmed::StalePolicy(point)));
            }
            Self::check_writer_parts(epoch, fence_state.floor, point.epoch, point.head)?;
            Self::check_revision_parts(fence_state.writer_revision, &point).map_err(Run::Done)?;
            let fresh =
                Self::classify(execution.stream, execution.offer, point).map_err(Run::Done)?;
            if fresh.head != expected {
                return Ok(Err(Unconfirmed::Conflict { actual: fresh.head }));
            }
            execution.revision = fresh.revision;
            self.admit(fence_state.claim).await?;
        }
    }

    pub(in crate::durable) async fn attempt(
        &self,
        writer: &mut Writer<A>,
        mut execution: Execution<'_, '_>,
        command: ErasedCommand<A>,
        progress: &mut ProgressOf<A>,
    ) -> RunOf<A> {
        let Writer {
            claim,
            floor,
            revision: writer_revision,
            cache,
        } = writer;
        let Cache::Ready(root) = cache else {
            return Run::Done(Resolution::Prepare(PrepareError::Unloaded));
        };
        let prepared = match command::prepare(PrepareInput {
            root,
            codec: self.family.codec.as_ref(),
            offer: execution.offer.command,
            command,
            receipts: self.receipts,
        }) {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(cause)) => return Run::Done(Resolution::Rejected(cause)),
            Err(cause) => return Run::Done(Resolution::Prepare(cause)),
        };
        if let Err(run) = self.admit(claim).await {
            return run;
        }
        let expected = prepared.write().expected;
        let mut fence_state = SubmitFence {
            claim,
            floor,
            writer_revision,
        };
        let submitted = match self
            .submit_prepared(&mut fence_state, &prepared, &mut execution, progress)
            .await
        {
            Ok(submitted) => submitted,
            Err(run) => {
                let discarded = prepared.discard();
                let settled = self.settle_refusal(run, progress);
                writer.discard_behind_floor();
                drop(discarded);
                return settled;
            }
        };
        let receipt = match submitted {
            Ok(receipt) => receipt,
            Err(unconfirmed) => {
                let discarded = prepared.discard();
                let settled =
                    self.settle_unconfirmed(writer, execution, expected, unconfirmed, progress);
                drop(discarded);
                return settled;
            }
        };
        let command::Confirmed { answer, cache } = prepared.confirm(receipt);
        let receipt_check = cache.as_ref().map(drop).map_err(|cause| *cause);
        if receipt_check.is_err() {
            self.report_store_fault();
        }
        let version = answer.receipt.version;
        progress.settle(Resolution::Committed {
            accepted: answer.accepted,
            version,
            receipt_check,
        });
        match cache {
            Ok(cache) => {
                writer.floor = version;
                if cache.apply().is_err() {
                    writer.cache = Cache::Reload;
                } else {
                    self.maybe_commit_snapshot(execution.stream, expected, version, &writer.cache)
                        .await;
                }
            }
            Err(_) => writer.cache = Cache::Reload,
        }
        Run::Settled
    }

    fn settle_unconfirmed(
        &self,
        writer: &mut Writer<A>,
        execution: Execution<'_, '_>,
        expected: Option<Version>,
        result: Unconfirmed<Backend::AllPosition>,
        progress: &mut ProgressOf<A>,
    ) -> RunOf<A> {
        let replacement = match &result {
            Unconfirmed::StaleAuthority { .. }
            | Unconfirmed::StalePolicy(_)
            | Unconfirmed::NotApplied(_) => None,
            _ => Some(Cache::Reload),
        };
        // The saga cursor resubmits an uncertain reaction under the same receipt key until the
        // store resolves it, so that uncertainty is recovered rather than escalated.
        let resubmitted = execution.offer.command.is_saga_reaction()
            && matches!(result, Unconfirmed::Uncertain(_));
        let run = Self::refused(writer, execution, expected, result);
        let settled = if resubmitted {
            Self::settle_resubmitted(run, progress)
        } else {
            self.settle_refusal(run, progress)
        };
        if let Some(replacement) = replacement {
            writer.cache = replacement;
        } else {
            writer.discard_behind_floor();
        }
        settled
    }

    fn settle_resubmitted(run: RunOf<A>, progress: &mut ProgressOf<A>) -> RunOf<A> {
        match run {
            Run::Done(result) => {
                progress.settle(result);
                Run::Settled
            }
            Run::Drain(result) => {
                progress.settle(result);
                Run::SettledDrain
            }
            settled @ (Run::Settled | Run::SettledDrain) => settled,
        }
    }

    async fn maybe_commit_snapshot(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        version: Option<Version>,
        cache: &Cache<A>,
    ) {
        if let (Some(new_version), Cache::Ready(root)) = (version, cache)
            && self.snapshots.should_persist(expected, new_version)
            && let Ok(state) = root.state()
        {
            self.snapshots
                .commit(
                    &self.family.store,
                    &self.family.codec,
                    stream,
                    new_version,
                    state,
                )
                .await;
        }
    }

    fn settle_refusal(&self, run: RunOf<A>, progress: &mut ProgressOf<A>) -> RunOf<A> {
        match run {
            Run::Done(result) => {
                if result.is_fatal_store_fault() {
                    self.report_store_fault();
                }
                progress.settle(result);
                Run::Settled
            }
            Run::Drain(result) => {
                if result.is_fatal_store_fault() {
                    self.report_store_fault();
                }
                progress.settle(result);
                Run::SettledDrain
            }
            settled @ (Run::Settled | Run::SettledDrain) => settled,
        }
    }

    fn refused(
        writer: &mut Writer<A>,
        execution: Execution<'_, '_>,
        expected: Option<Version>,
        submission: Unconfirmed<Backend::AllPosition>,
    ) -> RunOf<A> {
        let Execution {
            offer,
            stream,
            revision,
        } = execution;
        let result = match submission {
            Unconfirmed::Conflict { actual } => {
                writer.floor = writer.floor.max(actual);
                Resolution::Conflict { expected, actual }
            }
            Unconfirmed::StaleAuthority { current } => {
                let offered = writer.claim.epoch();
                let run = Self::check_epoch(offered, current).expect_err("native epoch differs");
                return run;
            }
            Unconfirmed::Regressed { actual } => Resolution::Regressed {
                floor: expected,
                actual,
            },
            Unconfirmed::Invalid(cause) => {
                return Run::Drain(Resolution::Inbox(cause));
            }
            Unconfirmed::NotApplied(cause) => Resolution::NotApplied(cause),
            Unconfirmed::Uncertain(cause) => Resolution::Uncertain(cause),
            Unconfirmed::StalePolicy(point) => {
                if let Err(run) = Self::check_writer(writer, point.epoch, point.head) {
                    return run;
                }
                if let Err(result) = Self::check_revision(writer, &point) {
                    return Run::Done(result);
                }
                match Self::classify(stream, offer, point) {
                    Err(result) => result,
                    Ok(fresh) => Resolution::PolicyChanged {
                        expected: revision,
                        current: fresh.revision,
                    },
                }
            }
            Unconfirmed::Replayed(record) => {
                Self::replayed(offer.command, CommandLookup::Recorded(record))
            }
            Unconfirmed::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
        };
        Run::Done(result)
    }

    fn replayed(
        command: &CommandOffer,
        lookup: CommandLookup<Backend::AllPosition>,
    ) -> Resolution<A> {
        match record::classify(command, lookup) {
            RecordedLookup::Matching(record) => Self::decode_record(record),
            RecordedLookup::Unreadable(record) => {
                Resolution::Unreadable(RecordError::Format(record.diagnostic()))
            }
            RecordedLookup::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            RecordedLookup::Missing => Resolution::Missing,
        }
    }
}
