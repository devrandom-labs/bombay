use core::num::NonZeroUsize;

use super::{
    ActivationId, DrainFailure, DrainProgress, DrainStage, DrainingSlot, EntitySlot,
    FailedDelivery, Generation, LifecycleEdge, Refusal, RetirementMode, SlotDecision, SlotEffect,
    SlotEffectBatch, SlotEvent, TransitionEvidence, decision, reject, reject_failed_delivery,
    retire_forced, retire_stale, traversed, with_effect,
};

pub(super) fn decide_draining<Command, Endpoint: Clone, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    event: SlotEvent<Command, Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match event {
        SlotEvent::Dispatch {
            dispatch_id,
            command,
        }
        | SlotEvent::ClaimActivation {
            dispatch_id,
            command,
            ..
        } => reject(
            EntitySlot::Draining(state),
            dispatch_id,
            command,
            Refusal::Draining,
        ),
        SlotEvent::DeliveryResolved {
            activation_id,
            failure,
        } => match state.activation_id.classify(activation_id, failure) {
            Generation::Current(failure) => resolve_draining_delivery(state, failure),
            Generation::Stale(failure) => {
                reject_failed_delivery(EntitySlot::Draining(state), failure, Refusal::Unavailable)
            }
        },
        SlotEvent::FenceAcknowledged { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => acknowledge_fence(state),
                Generation::Stale(()) => {
                    decision(EntitySlot::Draining(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::ForceDrain {
            activation_id,
            failure,
        } => match state.activation_id.classify(activation_id, failure) {
            Generation::Current(failure) => force_drain(state, failure, LifecycleEdge::ForceDrain),
            Generation::Stale(_) => {
                decision(EntitySlot::Draining(state), SlotEffectBatch::default())
            }
        },
        SlotEvent::Revoke { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => {
                    let failure = drain_failure(state.progress);
                    force_drain(state, failure, LifecycleEdge::Revoke)
                }
                Generation::Stale(()) => {
                    decision(EntitySlot::Draining(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::ActivationSucceeded {
            activation_id,
            lease,
            ..
        } => retire_stale(EntitySlot::Draining(state), activation_id, lease),
        _ => decision(EntitySlot::Draining(state), SlotEffectBatch::default()),
    }
}

fn resolve_draining_delivery<Command, Endpoint: Clone, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    failure: Option<FailedDelivery<Command>>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match state.progress {
        DrainProgress::FenceAcknowledgement => {
            reject_failed_delivery(EntitySlot::Draining(state), failure, Refusal::Unavailable)
        }
        // The count is non-zero by construction, so subtraction cannot
        // underflow; reaching zero means the last reservation resolved.
        DrainProgress::Reservations(pending) => {
            if let Some(remaining) = pending.get().checked_sub(1).and_then(NonZeroUsize::new) {
                reject_failed_delivery(
                    EntitySlot::Draining(DrainingSlot {
                        progress: DrainProgress::Reservations(remaining),
                        ..state
                    }),
                    failure,
                    Refusal::Unavailable,
                )
                .with_evidence(TransitionEvidence::SelfLoop)
            } else {
                let activation_id = state.activation_id;
                let endpoint = state.endpoint.clone();
                let next = EntitySlot::Draining(DrainingSlot {
                    progress: DrainProgress::FenceAcknowledgement,
                    ..state
                });
                with_effect(
                    reject_failed_delivery(next, failure, Refusal::Unavailable),
                    SlotEffect::EnqueueFence {
                        activation_id,
                        endpoint,
                    },
                )
                .with_evidence(TransitionEvidence::SelfLoop)
            }
        }
    }
}

fn acknowledge_fence<Command, Endpoint, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match state.progress {
        DrainProgress::Reservations(_) => {
            decision(EntitySlot::Draining(state), SlotEffectBatch::default())
        }
        DrainProgress::FenceAcknowledgement => traversed(
            EntitySlot::Retiring {
                activation_id: state.activation_id,
            },
            SlotEffectBatch::one(SlotEffect::Retire {
                activation_id: state.activation_id,
                lease: state.lease,
                retirement: RetirementMode::Graceful,
            }),
            LifecycleEdge::FenceAcknowledged,
        ),
    }
}

fn force_drain<Command, Endpoint, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    failure: DrainFailure,
    edge: LifecycleEdge,
) -> SlotDecision<Command, Endpoint, Lease> {
    retire_forced(state.activation_id, state.lease, failure, edge)
}

pub(super) const fn drain_failure(progress: DrainProgress) -> DrainFailure {
    match progress {
        DrainProgress::Reservations(count) => DrainFailure {
            stage: DrainStage::Reservations,
            outstanding_reservations: count.get(),
        },
        DrainProgress::FenceAcknowledgement => DrainFailure {
            stage: DrainStage::FenceAcknowledgement,
            outstanding_reservations: 0,
        },
    }
}

pub(super) fn decide_retiring<Command, Endpoint, Lease>(
    activation_id: ActivationId,
    event: SlotEvent<Command, Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match event {
        SlotEvent::Terminated {
            activation_id: observed,
        } => match activation_id.classify(observed, ()) {
            Generation::Current(()) => traversed(
                EntitySlot::Inactive,
                SlotEffectBatch::one(SlotEffect::Remove { activation_id }),
                LifecycleEdge::Terminated,
            ),
            Generation::Stale(()) => decision(
                EntitySlot::Retiring { activation_id },
                SlotEffectBatch::default(),
            ),
        },
        SlotEvent::Dispatch {
            dispatch_id,
            command,
        }
        | SlotEvent::ClaimActivation {
            dispatch_id,
            command,
            ..
        } => reject(
            EntitySlot::Retiring { activation_id },
            dispatch_id,
            command,
            Refusal::Draining,
        ),
        SlotEvent::ActivationSucceeded {
            activation_id: stale_id,
            lease,
            ..
        } => retire_stale(EntitySlot::Retiring { activation_id }, stale_id, lease),
        // A late failed delivery still owns its command; retirement already
        // moved authority, so the command returns as unavailable.
        SlotEvent::DeliveryResolved { failure, .. } => reject_failed_delivery(
            EntitySlot::Retiring { activation_id },
            failure,
            Refusal::Unavailable,
        ),
        _ => decision(
            EntitySlot::Retiring { activation_id },
            SlotEffectBatch::default(),
        ),
    }
}
