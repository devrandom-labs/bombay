//! `Mnesis::activate`, `Mnesis::deliver_reminder`, and pre-execution active-claim verification
//! (`REM-03`, `REM-05`, `REM-06`).

use mnesis::Version;
use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandLookup, PolicyInbox};

use crate::domain::durable::DeduplicationLookup;
use crate::entity::EntityId;
use crate::ports::reminder::{
    HostingEpoch, OwnedReminderHorizon, ReminderAuthority, ReminderDispatch, ReminderLookup,
    ReminderRefusal, ReminderScheduleMachine,
};

use super::super::ledger::{self, Window};
use super::super::mnesis_port::{
    Cache, Execution, FIRST_GENERATION, Fresh, HorizonBounds, IdOf, Mnesis, Offer, ProgressOf, Run,
    RunOf, RunPointMode, Session, Writer, WriterTarget,
};
use super::super::placement::{Assignments, PlacementScope};
use super::super::{CommandOffer, Decide, EventCodec, Hosted, Resolution};
use super::{MnesisReminders, MnesisRemindersError};

struct VerifyClaimInput<'a, Backend> {
    reminders: &'a MnesisReminders<Backend>,
    stream: &'a StreamKey,
    dispatch: &'a ReminderDispatch,
    writer_epoch: HostingEpoch,
    stream_head: Option<Version>,
    horizon: &'a OwnedReminderHorizon,
}

enum VerifyClaimError<StoreError> {
    Refused(ReminderRefusal),
    Store(MnesisRemindersError<StoreError>),
}

/// Verify that `dispatch` still matches an actively claimed, uncancelled, unrescheduled reminder
/// under `writer_epoch` before executing `A::handle` (`REM-06`).
async fn verify_active_claim<Backend: PolicyInbox + 'static>(
    input: VerifyClaimInput<'_, Backend>,
) -> Result<(), VerifyClaimError<Backend::Error>> {
    let VerifyClaimInput {
        reminders,
        stream,
        dispatch,
        writer_epoch,
        stream_head,
        horizon,
    } = input;
    let scope = dispatch.scope();
    let key = dispatch.key();
    let cached_row = reminders
        .scan_and_read_scope(scope, stream, stream_head, |scope_cache| {
            scope_cache.rows.get(key).cloned()
        })
        .await
        .map_err(VerifyClaimError::Store)?;
    let synced_head =
        match cached_row {
            Some(mut row) => {
                reminders
                    .sync_row_slots(scope, stream, key, &mut row)
                    .await
                    .map_err(VerifyClaimError::Store)?;
                Some(row.effective_head(key.clone()).map_err(|cause| {
                    VerifyClaimError::Store(MnesisRemindersError::Malformed(cause))
                })?)
            }
            None => None,
        };

    let lookup = match &synced_head {
        Some(head) => ReminderLookup::Loaded(head.as_head()),
        None => ReminderLookup::Missing(key.as_key()),
    };
    let window = horizon.as_window();
    let dedup_key = dispatch.token().as_token().deduplication_key();
    let fence = window
        .classify_scoped::<()>(
            &dedup_key,
            dispatch.original(),
            DeduplicationLookup::Missing(dedup_key),
        )
        .map_err(|stop| {
            VerifyClaimError::Store(MnesisRemindersError::Malformed(format!(
                "verified reminder delivery horizon rejected eligible command generation: {stop:?}"
            )))
        })?;
    let authority = ReminderAuthority::new(scope.as_scope(), Some(writer_epoch));
    let delivery = dispatch.delivery().as_delivery();
    let machine = ReminderScheduleMachine::new(key.as_key(), writer_epoch);
    let _consumption = machine
        .consume(authority, lookup, &delivery, &fence)
        .map_err(VerifyClaimError::Refused)?;
    Ok(())
}

impl<Backend, A, Codec, Authority> Mnesis<Backend, A, Codec, Authority>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    async fn verify_resident_writer(
        &self,
        stream: &StreamKey,
        writer: &mut Writer<A, Codec>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let store = self.family.store.raw();
        let read = match ledger::read_policy(store, stream, None).await {
            Ok(read) => read,
            Err(cause) => return Run::Done(Resolution::Read(cause)),
        };
        let window = match Window::read(stream.as_bytes(), read.policy) {
            Ok(window) => window,
            Err(cause) => {
                return Run::Done(Resolution::Policy {
                    cause,
                    observed: None,
                });
            }
        };
        if let Err(run) = Self::check_writer(writer, read.epoch.map(HostingEpoch::new), read.head) {
            return run;
        }
        if let Err(result) =
            Self::check_revision_policy(&mut writer.revision, Some(window.revision))
        {
            return Run::Done(result);
        }
        if let Err(run) = self.admit(&mut writer.claim).await {
            return run;
        }
        Run::Done(Resolution::Activated(writer.claim.epoch()))
    }

    async fn activate_cold_writer(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        writer: &mut Option<Writer<A, Codec>>,
        selected: Option<&PlacementScope>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let store = self.family.store.raw();
        let mut read = match ledger::read_policy(store, stream, None).await {
            Ok(read) => read,
            Err(cause) => return Run::Done(Resolution::Read(cause)),
        };
        if read.policy.is_none() && read.epoch.is_none() && read.head.is_none() {
            if let Err(cause) = ledger::open_initial(store, stream, FIRST_GENERATION).await {
                return Run::Done(Resolution::Advance(cause));
            }
            read = match ledger::read_policy(store, stream, None).await {
                Ok(read) => read,
                Err(cause) => return Run::Done(Resolution::Read(cause)),
            };
        }
        let window = match Window::read(stream.as_bytes(), read.policy) {
            Ok(window) => window,
            Err(cause) => {
                return Run::Done(Resolution::Policy {
                    cause,
                    observed: None,
                });
            }
        };
        let target = selected
            .zip(progress.host())
            .map(|(scope, host)| WriterTarget {
                scope,
                holder: &host.holder,
            });
        let claim = match self
            .claim(id, stream, read.epoch.map(HostingEpoch::new), target)
            .await
        {
            Ok(claim) => claim,
            Err(cause) => return Run::Drain(Resolution::Authority(cause)),
        };
        let active_writer = writer.insert(Writer {
            claim,
            floor: read.head,
            revision: window.revision,
            cache: Cache::Reload,
        });
        self.hydrate_activated_writer(id, stream, active_writer, progress)
            .await
    }

    async fn hydrate_activated_writer(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        active_writer: &mut Writer<A, Codec>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let store = self.family.store.raw();
        let post_read = match ledger::read_policy(store, stream, None).await {
            Ok(read) => read,
            Err(cause) => return Run::Done(Resolution::Read(cause)),
        };
        let post_window = match Window::read(stream.as_bytes(), post_read.policy) {
            Ok(window) => window,
            Err(cause) => {
                return Run::Done(Resolution::Policy {
                    cause,
                    observed: None,
                });
            }
        };
        if let Err(run) = Self::check_writer(
            active_writer,
            post_read.epoch.map(HostingEpoch::new),
            post_read.head,
        ) {
            return run;
        }
        if let Err(result) =
            Self::check_revision_policy(&mut active_writer.revision, Some(post_window.revision))
        {
            return Run::Done(result);
        }
        let fresh = Fresh {
            epoch: post_read.epoch.map(HostingEpoch::new),
            head: post_read.head,
            revision: post_window.revision,
            horizon: Some(HorizonBounds {
                issued_through: post_window.current.issued_through(),
                expired_through: post_window.current.expired_through(),
            }),
        };
        if let Err(run) = self
            .load(active_writer, id, stream, &fresh, &progress.scans)
            .await
        {
            return run;
        }
        Run::Done(Resolution::Activated(active_writer.claim.epoch()))
    }

    /// Acquire or verify this activation's active writer claim and hydrated root (`REM-03`, `REM-06`).
    ///
    /// When `session.writer` is already active, checks `read_policy`, `Window::read`, `check_writer`,
    /// `check_revision_policy`, and `admit`, returning the held epoch without bumping it.
    pub(in crate::durable) async fn activate(
        &self,
        session: &mut Session<A, Codec>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Session { id, stream, writer } = session;
        let selected = match self.check_scope(id, progress.host()) {
            Ok(scope) => scope,
            Err(cause) => return Run::Done(Resolution::Authority(cause)),
        };
        if let Some(active) = writer {
            return self.verify_resident_writer(stream, active).await;
        }
        self.activate_cold_writer(id, stream, writer, selected.as_ref(), progress)
            .await
    }

    async fn verify_delivery_claim(
        &self,
        stream: &StreamKey,
        dispatch: &ReminderDispatch,
        writer: &Writer<A, Codec>,
        horizon_bounds: Option<HorizonBounds>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        let Some(bounds) = horizon_bounds else {
            return Err(Run::Done(Resolution::ReminderStore(
                MnesisRemindersError::Malformed(
                    "classified reminder delivery lacked command horizon".to_owned(),
                ),
            )));
        };
        let horizon = match OwnedReminderHorizon::new(
            dispatch.scope().clone(),
            bounds.issued_through,
            bounds.expired_through,
        ) {
            Ok(horizon) => horizon,
            Err(cause) => {
                return Err(Run::Done(Resolution::ReminderStore(
                    MnesisRemindersError::Malformed(format!(
                        "classified reminder delivery horizon invalid: {cause:?}"
                    )),
                )));
            }
        };
        let reminders = self.reminders();
        let verify_input = VerifyClaimInput {
            reminders: &reminders,
            stream,
            dispatch,
            writer_epoch: writer.claim.epoch(),
            stream_head: writer.floor,
            horizon: &horizon,
        };
        verify_active_claim(verify_input).await.map_err(|cause| {
            Run::Done(match cause {
                VerifyClaimError::Refused(refusal) => Resolution::ReminderRefused(refusal),
                VerifyClaimError::Store(err) => Resolution::ReminderStore(err),
            })
        })
    }

    /// Execute a claimed reminder delivery with strict 1:1 `Writer` <-> `HostingEpoch` fencing,
    /// idempotent duplicate classification, and pre-execution active-claim verification
    /// (`REM-05`, `REM-06`).
    pub(in crate::durable) async fn deliver_reminder(
        &self,
        session: &mut Session<A, Codec>,
        dispatch: &ReminderDispatch,
        command: Box<dyn Decide<A>>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        if dispatch.scope() != &self.outbox_scope(&session.id) {
            return Run::Done(Resolution::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        }
        let command_offer =
            CommandOffer::reminder_delivery(dispatch.token().clone(), dispatch.original());
        let offer = Offer {
            key: ledger::key(&session.stream, &command_offer),
            command: &command_offer,
        };
        let Session { id, stream, writer } = session;
        if let Err(cause) = self.check_scope(id, progress.host()) {
            return Run::Done(Resolution::Authority(cause));
        }
        let point_mode = if writer.is_some() {
            RunPointMode::Loaded
        } else {
            RunPointMode::ExecuteUnloaded
        };
        let point = match self.read_run_point(stream, &offer, point_mode).await {
            Ok(point) => point,
            Err(result) => return Run::Done(result),
        };
        if point.policy.is_none()
            && point.epoch.is_none()
            && point.head.is_none()
            && matches!(point.lookup, CommandLookup::Missing)
        {
            let mismatch = dispatch
                .epoch()
                .check(None)
                .expect_err("non-zero HostingEpoch mismatches pristine None");
            return Run::Done(Resolution::ReminderRefused(ReminderRefusal::EpochFenced(
                mismatch,
            )));
        }
        if let Err(run) = Self::check_point(writer.as_mut(), &point, Some(command.as_ref())) {
            return run;
        }
        let fresh = match Self::classify(stream, &offer, point, progress) {
            Ok(fresh) => fresh,
            Err(result) => return Run::Done(result),
        };
        let Some(writer) = writer else {
            if let Err(mismatch) = dispatch.epoch().check(fresh.epoch) {
                return Run::Done(Resolution::ReminderRefused(ReminderRefusal::EpochFenced(
                    mismatch,
                )));
            }
            return Run::Done(Resolution::WriterNotActive {
                observed: dispatch.epoch(),
            });
        };
        if let Err(mismatch) = dispatch.epoch().check(Some(writer.claim.epoch())) {
            return Run::Done(Resolution::ReminderRefused(ReminderRefusal::EpochFenced(
                mismatch,
            )));
        }
        if let Err(run) = self.load(writer, id, stream, &fresh, &progress.scans).await {
            return run;
        }
        if let Err(run) = self
            .verify_delivery_claim(stream, dispatch, writer, fresh.horizon)
            .await
        {
            return run;
        }
        let execution = Execution {
            offer: &offer,
            stream,
            revision: fresh.revision,
        };
        self.attempt(id, writer, execution, command, progress).await
    }
}
