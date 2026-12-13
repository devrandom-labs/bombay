use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroUsize};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, EndpointAddress, Never, NoBirths,
    Protocol, User,
};
use behavior_actors::Activate;
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyOutcome, ProxyPhase, StableProxy,
};
use behavior_actors::worker::ImmediateStartup;

use super::{
    ActivationId, ActiveSlot, DispatchId, DrainProgress, DrainStage, DrainingSlot, EntitySlot,
    Refusal, ReservationCount, RetirementMode, SlotEffect, SlotEffectBatch, SlotEvent,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ProxyAddress;

impl Address for ProxyAddress {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ProxyEndpoint;

struct ProxyInstalled<B: Behavior>(ProxyEndpoint, PhantomData<fn() -> B>);

impl<B: Behavior> Clone for ProxyInstalled<B> {
    fn clone(&self) -> Self {
        Self(self.0, PhantomData)
    }
}

impl EndpointAddress for ProxyAddress {
    type Established<P>
        = ProxyEndpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = ProxyInstalled<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.0
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ProxyWorker(u8);

impl Protocol for ProxyWorker {
    type Addr = ProxyAddress;
    type Msg = ();
}

impl Behavior for ProxyWorker {
    type Protocol = Self;
    type Event = User<ProxyAddress, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

fn activation(value: u64) -> ActivationId {
    ActivationId::new(NonZeroU64::new(value).unwrap())
}

fn dispatch(value: u64) -> DispatchId {
    DispatchId(NonZeroU64::new(value).unwrap())
}

#[test]
fn concurrent_demand_starts_one_activation_and_bounds_waiters() {
    let first = EntitySlot::<u8, u8, u8>::Inactive.decide(SlotEvent::ClaimActivation {
        activation_id: activation(1),
        dispatch_id: dispatch(1),
        command: 10,
        waiter_limit: NonZeroUsize::new(2).unwrap(),
    });
    assert!(matches!(
        first.effects.as_slice(),
        [SlotEffect::StartActivation { .. }]
    ));

    let second = first.state.decide(SlotEvent::Dispatch {
        dispatch_id: dispatch(2),
        command: 20,
    });
    assert!(second.effects.as_slice().is_empty());
    let third = second.state.decide(SlotEvent::Dispatch {
        dispatch_id: dispatch(3),
        command: 30,
    });
    assert!(matches!(
        third.effects.as_slice(),
        [SlotEffect::Reject {
            command: 30,
            reason: Refusal::Busy,
            ..
        }]
    ));
}

#[test]
fn drain_waits_for_reserved_delivery_before_enqueuing_fence() {
    let active = EntitySlot::<u8, u8, u8>::Active(ActiveSlot {
        activation_id: activation(2),
        endpoint: 7,
        lease: 9,
        reservations: ReservationCount::Pending(NonZeroUsize::MIN),
    });
    let draining = active.decide(SlotEvent::BeginDrain {
        activation_id: activation(2),
    });
    assert!(draining.effects.as_slice().is_empty());

    let resolved = draining.state.decide(SlotEvent::DeliveryResolved {
        activation_id: activation(2),
        failure: None,
    });
    assert!(matches!(
        resolved.effects.as_slice(),
        [SlotEffect::EnqueueFence { .. }]
    ));

    let acknowledged = resolved.state.decide(SlotEvent::FenceAcknowledged {
        activation_id: activation(2),
    });
    assert!(matches!(
        acknowledged.effects.as_slice(),
        [SlotEffect::Retire {
            retirement: RetirementMode::Graceful,
            ..
        }]
    ));
}

#[test]
fn draining_never_reopens_admission() {
    let draining = EntitySlot::<u8, u8, u8>::Draining(DrainingSlot {
        activation_id: activation(3),
        endpoint: 3,
        lease: 3,
        progress: DrainProgress::FenceAcknowledgement,
    });
    let refused = draining.decide(SlotEvent::Dispatch {
        dispatch_id: dispatch(8),
        command: 9,
    });
    assert!(matches!(refused.state, EntitySlot::Draining(_)));
    assert!(matches!(
        refused.effects.as_slice(),
        [SlotEffect::Reject {
            reason: Refusal::Draining,
            command: 9,
            ..
        }]
    ));
}

#[test]
fn entity_first_demand_is_not_stable_proxy_worker_start() {
    let first = EntitySlot::<u8, u8, u8>::Inactive.decide(SlotEvent::ClaimActivation {
        activation_id: activation(1),
        dispatch_id: dispatch(1),
        command: 10,
        waiter_limit: NonZeroUsize::new(2).unwrap(),
    });
    let second = first.state.decide(SlotEvent::Dispatch {
        dispatch_id: dispatch(2),
        command: 20,
    });

    assert!(second.effects.as_slice().is_empty());
    assert!(matches!(second.state, EntitySlot::Activating(_)));

    let initialized = StableProxy::<ProxyWorker, ImmediateStartup>::immediate()
        .initialize()
        .unwrap_or_else(|_| panic!("proxy initialization is pure"));
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(ProxyWorker(1)))
        .unwrap_or_else(|_| panic!("the first worker start is accepted"));
    assert_eq!(proxy.phase(), ProxyPhase::Creating);
    assert_eq!(started.creates.len(), 1);

    let overlap = proxy
        .on(ProxyControl::start(ProxyWorker(2)))
        .unwrap_or_else(|_| panic!("the overlapping worker start is classified"));
    assert!(overlap.creates.is_empty());
    assert!(overlap.sends.diagnostics.is_empty());
    let outcome = overlap
        .sends
        .owner_outcomes
        .into_requests()
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("the overlapping worker returns to its owner"))
        .into_inner();
    match outcome {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Overlap {
                    worker,
                    startup: activation,
                    phase,
                },
        } => {
            assert_eq!(worker, ProxyWorker(2));
            assert_eq!(activation, ImmediateStartup);
            assert_eq!(phase, ProxyPhase::Creating);
        }
        _ => panic!("the proxy returned a different owner outcome"),
    }
}

fn active_after_hydration_failure_and_retry() -> EntitySlot<u8, u8, u8> {
    let first = EntitySlot::<u8, u8, u8>::Inactive.decide(SlotEvent::ClaimActivation {
        activation_id: activation(1),
        dispatch_id: dispatch(1),
        command: 10,
        waiter_limit: NonZeroUsize::new(2).unwrap(),
    });
    assert!(matches!(
        first.effects.as_slice(),
        [SlotEffect::StartActivation { activation_id }] if *activation_id == activation(1)
    ));
    let second = first.state.decide(SlotEvent::Dispatch {
        dispatch_id: dispatch(2),
        command: 20,
    });
    assert!(second.effects.as_slice().is_empty());
    let failed = second.state.decide(SlotEvent::ActivationFailed {
        activation_id: activation(1),
    });
    assert!(matches!(failed.state, EntitySlot::Inactive));
    assert!(matches!(
        failed.effects.as_slice(),
        [
            SlotEffect::Reject {
                dispatch_id: first_dispatch,
                command: 10,
                reason: Refusal::Unavailable,
            },
            SlotEffect::Reject {
                dispatch_id: second_dispatch,
                command: 20,
                reason: Refusal::Unavailable,
            },
            SlotEffect::Remove { activation_id },
        ] if *first_dispatch == dispatch(1)
            && *second_dispatch == dispatch(2)
            && *activation_id == activation(1)
    ));

    let replacement = failed.state.decide(SlotEvent::ClaimActivation {
        activation_id: activation(2),
        dispatch_id: dispatch(3),
        command: 30,
        waiter_limit: NonZeroUsize::new(2).unwrap(),
    });
    let activated = replacement.state.decide(SlotEvent::ActivationSucceeded {
        activation_id: activation(2),
        endpoint: 7,
        lease: 9,
    });
    assert!(matches!(
        activated.effects.as_slice(),
        [SlotEffect::Deliver {
            activation_id,
            dispatch_id,
            endpoint: 7,
            command: 30,
        }] if *activation_id == activation(2) && *dispatch_id == dispatch(3)
    ));
    let delivered = activated.state.decide(SlotEvent::DeliveryResolved {
        activation_id: activation(2),
        failure: None,
    });
    assert!(delivered.effects.as_slice().is_empty());
    delivered.state
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn entity_trace_owns_hydration_waiters_fence_and_runtime_generation() {
    let stale = active_after_hydration_failure_and_retry().decide(SlotEvent::ActivationSucceeded {
        activation_id: activation(1),
        endpoint: 1,
        lease: 2,
    });
    assert!(matches!(
        stale.state,
        EntitySlot::Active(ref active) if active.activation_id == activation(2)
    ));
    assert!(matches!(
        stale.effects.as_slice(),
        [SlotEffect::Retire {
            activation_id,
            lease: 2,
            retirement: RetirementMode::Forced(failure),
        }] if *activation_id == activation(1)
            && failure.stage == DrainStage::Retirement
            && failure.outstanding_reservations == 0
    ));

    let draining = stale.state.decide(SlotEvent::BeginDrain {
        activation_id: activation(2),
    });
    assert!(matches!(draining.state, EntitySlot::Draining(_)));
    assert!(matches!(
        draining.effects.as_slice(),
        [SlotEffect::EnqueueFence {
            activation_id,
            endpoint: 7,
        }] if *activation_id == activation(2)
    ));
    let stale_fence = draining.state.decide(SlotEvent::FenceAcknowledged {
        activation_id: activation(1),
    });
    assert!(matches!(stale_fence.state, EntitySlot::Draining(_)));
    assert!(stale_fence.effects.as_slice().is_empty());
    let fenced = stale_fence.state.decide(SlotEvent::FenceAcknowledged {
        activation_id: activation(2),
    });
    assert!(matches!(
        fenced.state,
        EntitySlot::Retiring { activation_id } if activation_id == activation(2)
    ));
    assert!(matches!(
        fenced.effects.as_slice(),
        [SlotEffect::Retire {
            activation_id,
            lease: 9,
            retirement: RetirementMode::Graceful,
        }] if *activation_id == activation(2)
    ));
    let stale_termination = fenced.state.decide(SlotEvent::Terminated {
        activation_id: activation(1),
    });
    assert!(matches!(
        stale_termination.state,
        EntitySlot::Retiring { activation_id } if activation_id == activation(2)
    ));
    assert!(stale_termination.effects.as_slice().is_empty());
    let terminated = stale_termination.state.decide(SlotEvent::Terminated {
        activation_id: activation(2),
    });
    assert!(matches!(terminated.state, EntitySlot::Inactive));
    assert!(matches!(
        terminated.effects.as_slice(),
        [SlotEffect::Remove { activation_id }] if *activation_id == activation(2)
    ));
}

#[test]
fn effect_batch_has_identity_and_associative_order() {
    let a = SlotEffectBatch::<u8, u8, u8>::one(SlotEffect::Remove {
        activation_id: activation(1),
    });
    let b = SlotEffectBatch::one(SlotEffect::Remove {
        activation_id: activation(2),
    });
    let combined = SlotEffectBatch::default() + a + b;

    assert!(matches!(
        combined.as_slice(),
        [
            SlotEffect::Remove { activation_id: first },
            SlotEffect::Remove { activation_id: second }
        ] if *first == activation(1) && *second == activation(2)
    ));
}

mod family_closure_tests {
    use core::num::{NonZeroU64, NonZeroUsize};

    use super::super::{
        ActivatingSlot, ActivationId, ActivationWaiter, ActiveSlot, ClosedSlot, DispatchId,
        DrainFailure, DrainProgress, DrainStage, DrainingSlot, EntitySlot, PendingSlotRetirement,
        Refusal, ReservationCount, SlotDrainDisposition, SlotEffect,
    };

    #[test]
    fn closed_active_slot_moves_exact_fence_inputs_without_clone() {
        let activation = ActivationId::new(NonZeroU64::MIN);
        let mut endpoint_values = vec![17_u8, 43];
        let endpoint_allocation = endpoint_values.as_ptr();
        let endpoint = endpoint_values.as_mut_slice();
        let lease = vec![31_u8, 61];
        let lease_allocation = lease.as_ptr();
        let state = EntitySlot::<Vec<u8>, _, _>::Active(ActiveSlot {
            activation_id: activation,
            endpoint,
            lease,
            reservations: ReservationCount::Drained,
        });
        let ClosedSlot {
            state,
            effects,
            retirement,
        } = state.close_family();
        let EntitySlot::Retiring { activation_id } = state else {
            panic!("retirement owns lease")
        };
        let Some(PendingSlotRetirement {
            activation_id: observed,
            endpoint,
            lease,
            drain,
        }) = retirement
        else {
            panic!("original fence inputs")
        };
        assert_eq!(activation_id, activation);
        assert_eq!(observed, activation);
        assert_eq!(&*endpoint, &[17, 43]);
        assert_eq!(endpoint.as_ptr(), endpoint_allocation);
        assert_eq!(lease, [31, 61]);
        assert_eq!(lease.as_ptr(), lease_allocation);
        assert_eq!(drain, SlotDrainDisposition::FenceRequired);
        assert!(effects.as_slice().is_empty());
    }

    #[test]
    fn closed_unstarted_activation_returns_every_original_waiter() {
        let activation = ActivationId::new(NonZeroU64::MIN);
        let first = vec![17_u8, 43];
        let allocation = first.as_ptr();
        let first_dispatch = DispatchId::new(NonZeroU64::MIN);
        let second_dispatch = DispatchId::new(NonZeroU64::new(2).unwrap());
        let state = EntitySlot::<_, Vec<u8>, Vec<u8>>::Activating(ActivatingSlot {
            activation_id: activation,
            waiters: vec![
                ActivationWaiter {
                    dispatch_id: first_dispatch,
                    command: first,
                },
                ActivationWaiter {
                    dispatch_id: second_dispatch,
                    command: vec![31, 61],
                },
            ],
            waiter_limit: NonZeroUsize::new(2).unwrap(),
        });
        let ClosedSlot {
            state,
            effects,
            retirement,
        } = state.close_family();
        let [
            SlotEffect::Reject {
                dispatch_id: first,
                command: first_command,
                reason: first_reason,
            },
            SlotEffect::Reject {
                dispatch_id: second,
                command: second_command,
                reason: second_reason,
            },
            SlotEffect::Remove { activation_id },
        ] = effects.as_slice()
        else {
            panic!("whole ordered return")
        };
        assert!(matches!(state, EntitySlot::Inactive));
        assert!(retirement.is_none());
        assert_eq!(*first, first_dispatch);
        assert_eq!(*second, second_dispatch);
        assert_eq!(first_command, &[17, 43]);
        assert_eq!(first_command.as_ptr(), allocation);
        assert_eq!(second_command, &[31, 61]);
        assert_eq!(*first_reason, Refusal::Shutdown);
        assert_eq!(*second_reason, Refusal::Shutdown);
        assert_eq!(*activation_id, activation);
    }

    #[test]
    fn closed_incomplete_drain_retains_actual_stage_and_affine_lease() {
        let activation = ActivationId::new(NonZeroU64::MIN);
        for (progress, expected) in [
            (
                DrainProgress::Reservations(NonZeroUsize::new(2).unwrap()),
                DrainFailure {
                    stage: DrainStage::Reservations,
                    outstanding_reservations: 2,
                },
            ),
            (
                DrainProgress::FenceAcknowledgement,
                DrainFailure {
                    stage: DrainStage::FenceAcknowledgement,
                    outstanding_reservations: 0,
                },
            ),
        ] {
            let lease = vec![31_u8, 61];
            let allocation = lease.as_ptr();
            let mut endpoint_values = [17_u8, 43];
            let state = EntitySlot::<Vec<u8>, _, _>::Draining(DrainingSlot {
                activation_id: activation,
                endpoint: &mut endpoint_values[..],
                lease,
                progress,
            });
            let ClosedSlot {
                state,
                effects,
                retirement,
            } = state.close_family();
            let EntitySlot::Retiring { activation_id } = state else {
                panic!("exact retiring slot")
            };
            let Some(PendingSlotRetirement {
                activation_id: observed,
                endpoint,
                lease,
                drain,
            }) = retirement
            else {
                panic!("available authority")
            };
            assert_eq!(activation_id, activation);
            assert_eq!(observed, activation);
            assert_eq!(&*endpoint, &[17, 43]);
            assert_eq!(lease, [31, 61]);
            assert_eq!(lease.as_ptr(), allocation);
            assert_eq!(drain, SlotDrainDisposition::Forced(expected));
            assert!(effects.as_slice().is_empty());
        }
    }
}
