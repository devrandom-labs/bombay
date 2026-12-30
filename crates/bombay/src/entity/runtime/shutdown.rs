//! Family shutdown: drain and join every owned task, or give up at a deadline.

use core::hash::Hash;
use std::sync::{Arc, PoisonError};

use super::super::directory::SlotRow;
use super::super::lifecycle::{PendingSlotRetirement, SlotDrainDisposition};
use super::super::task_group::{CompletedShutdown, EntityTaskRecord};
use super::super::{
    DrainFailure, DrainStage, EntityShutdown, EntityShutdownDisposition, FailedRetirement,
    RetirementMode, UnsettledEntity,
};
#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
use super::EntityReceptionist;
use super::{
    DirectoryArc, EntityAdmission, EntityRuntime, FenceFailure, LocalEntityRuntime,
    RetirementRecord, Runtime,
};

impl<Id, Command, Port> Runtime<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    fn close_admission(&self) {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *admission = EntityAdmission::Closed;
        drop(admission);
        self.port.residency_changed();
    }
}

impl<Id, Command, Port> EntityRuntime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Close admission, settle installed work, drain every represented exact
    /// incarnation, join every lifecycle task, and close the task group.
    ///
    /// # Panics
    ///
    /// Panics after synchronization poison or if an internal lifecycle law is
    /// violated by late task scheduling, an unmatched task completion, or a
    /// represented slot that survives the drain without a task failure.
    #[expect(
        clippy::too_many_lines,
        reason = "one affine shutdown claim joins all owned tasks before consuming original family rows"
    )]
    pub async fn shutdown(&self) -> EntityShutdown<Port::TaskFailure, Port::RetirementFailure, Id> {
        self.inner.close_admission();
        let Some(mut claim) = self.inner.tasks.claim() else {
            return EntityShutdown::AlreadyClaimed;
        };
        self.inner.tasks.wait_idle().await;
        Self::join_owned(claim.take_tasks()).await;
        claim.record_drain(|| self.inner.directory.take_family());

        let rows = claim.rows(|row| SlotRow {
            id: DirectoryArc::clone(&row.id),
            slot: DirectoryArc::clone(&row.slot),
        });
        // Closed-family transitions consume available leases without user clones.
        // Retained original effect leaves remain in each slot until interpreted.
        for SlotRow { id, slot } in &rows {
            let retirement = slot.close_family();
            self.inner
                .interpret_closed_slot(DirectoryArc::clone(id), DirectoryArc::clone(slot));
            if let Some(PendingSlotRetirement {
                activation_id: activation,
                endpoint,
                lease,
                drain,
            }) = retirement
            {
                let runtime = Arc::clone(&self.inner);
                let id = DirectoryArc::clone(id);
                let slot = DirectoryArc::clone(slot);
                self.inner.spawn_owned(async move {
                    let mode = match drain {
                        SlotDrainDisposition::FenceRequired => {
                            match runtime.port.fence(endpoint).await {
                                Ok(()) => RetirementMode::Graceful,
                                Err(failure) => RetirementMode::Forced(DrainFailure {
                                    stage: match failure {
                                        FenceFailure::Enqueue => DrainStage::FenceEnqueue,
                                        FenceFailure::Acknowledgement => {
                                            DrainStage::FenceAcknowledgement
                                        }
                                    },
                                    outstanding_reservations: 0,
                                }),
                            }
                        }
                        SlotDrainDisposition::Forced(failure) => RetirementMode::Forced(failure),
                    };
                    runtime
                        .retire_owned(SlotRow { id, slot }, activation, lease, mode)
                        .await;
                });
            }
        }
        loop {
            self.inner.tasks.wait_idle().await;
            Self::join_owned(claim.take_tasks()).await;
            if !rows.iter().any(|row| row.slot.has_pending()) {
                break;
            }
            for SlotRow { id, slot } in &rows {
                self.inner
                    .interpret_closed_slot(DirectoryArc::clone(id), DirectoryArc::clone(slot));
            }
        }
        drop(rows);
        // Retiring the actors can release their waits while durable jobs still own replies.
        #[cfg(feature = "durable")]
        Self::join_owned(claim.take_jobs()).await;
        let CompletedShutdown {
            represented,
            rows,
            mut retirements,
            failures,
        } = claim.complete();
        let mut entities = Vec::new();
        for SlotRow { id, slot } in rows {
            let disposition = slot.shutdown_disposition();
            let retirement_failures = retirements
                .extract_if(.., |record| {
                    record
                        .slot
                        .as_ref()
                        .is_some_and(|original| DirectoryArc::ptr_eq(original, &slot))
                })
                .map(
                    |RetirementRecord {
                         activation,
                         mode,
                         failure,
                         ..
                     }| FailedRetirement {
                        activation,
                        mode,
                        failure,
                    },
                )
                .collect();
            // No reference to a key escapes a completed lifecycle task or callback.
            let Ok(id) = DirectoryArc::try_unwrap(id) else {
                panic!("original family key still owned after all task joins");
            };
            entities.push(UnsettledEntity {
                id,
                disposition,
                retirement_failures,
            });
        }
        for RetirementRecord {
            id,
            slot,
            activation,
            mode,
            failure,
        } in retirements
        {
            assert!(
                slot.is_none(),
                "mapped retirement failure lost its original family row"
            );
            let Ok(id) = DirectoryArc::try_unwrap(id) else {
                panic!("transient retirement key still owned after task joins");
            };
            entities.push(UnsettledEntity {
                id,
                disposition: EntityShutdownDisposition::Inactive,
                retirement_failures: vec![FailedRetirement {
                    activation,
                    mode,
                    failure,
                }],
            });
        }
        if failures.is_empty()
            && entities.iter().all(|entity| {
                entity.disposition.is_inactive() && entity.retirement_failures.is_empty()
            })
        {
            EntityShutdown::Settled {
                represented,
                entities: entities.into_iter().map(|entity| entity.id).collect(),
            }
        } else {
            EntityShutdown::Unsettled {
                represented,
                entities,
                failures,
            }
        }
    }

    async fn join_owned(tasks: &mut [EntityTaskRecord<Port::Task, Port::TaskFailure>]) {
        for task in tasks {
            let EntityTaskRecord::Unjoined(handle) = task else {
                continue;
            };
            *task = match Port::join(handle).await {
                Ok(()) => EntityTaskRecord::Joined,
                Err(failure) => EntityTaskRecord::Failed(failure),
            };
        }
    }

    /// Give up on a shutdown whose deadline passed, without waiting for anything.
    ///
    /// The [`Self::shutdown`] future must have been dropped: its claim then hands
    /// every unjoined task back, and each is aborted here. A command still
    /// waiting for its activation is refused, because it never reached an entity.
    /// One whose delivery was cut short reports [`AdmissionFailure::Abandoned`].
    /// Dropping a resident's lease requests that its actor stop.
    ///
    /// [`AdmissionFailure::Abandoned`]: super::AdmissionFailure::Abandoned
    pub(crate) fn abandon(&self) -> EntityShutdown<Port::TaskFailure, Port::RetirementFailure, Id> {
        self.inner.close_admission();
        let Some(aborted) = self.inner.tasks.abandon(Port::abort) else {
            return EntityShutdown::AlreadyClaimed;
        };
        // From here on, a task these effects schedule is aborted as it registers.
        for SlotRow { id, slot } in self.inner.directory.take_family() {
            drop(slot.close_family());
            self.inner.interpret_closed_slot(id, slot);
        }
        EntityShutdown::Abandoned { aborted }
    }
}

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
impl<Id, Command, Port> EntityReceptionist<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    pub(crate) async fn shutdown_for_test(
        &self,
    ) -> EntityShutdown<Port::TaskFailure, Port::RetirementFailure, Id> {
        EntityRuntime {
            inner: Arc::clone(&self.inner),
        }
        .shutdown()
        .await
    }
}
