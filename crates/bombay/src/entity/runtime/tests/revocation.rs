//! Exact-incarnation drain witnesses over the native Bombay runtime.

use core::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use behavior::{MessageProtocol, Never};
use tokio::runtime::Handle;

use super::super::durable_work::revocation;
use super::super::{EntityRuntime, Revocation};
use super::Balances;
use crate::MailboxCapacity;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::bombay::bombay_entity_runtime;
use crate::entity::family::EntityMetricState;
use crate::entity::{
    ActivationId, DirectoryConfig, EntityCapacity, EntityId, EntityShutdown, LifecycleEdge,
    LifecyclePhase, TransitionEvidence,
};
use crate::interface::ActorInterface;
use crate::topology::AppSpaces;

#[tokio::test(flavor = "current_thread")]
async fn revocation_names_only_the_requested_incarnation() {
    let addresses = ApplicationAddresses::new();
    let caller = ActorInterface::new((), addresses.clone(), MailboxCapacity::default())
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the actual external origin is established");
    let records = Arc::new(Balances::default());
    let native = bombay_entity_runtime(
        Arc::clone(&records),
        Arc::new(AppSpaces::default()),
        addresses,
        EntityCapacity::new(
            NonZeroUsize::new(1).expect("one"),
            NonZeroUsize::new(2).expect("two"),
        )
        .expect("valid entity capacity"),
        Arc::new(EntityMetricState::default()),
        Handle::current(),
        MailboxCapacity::default(),
    );
    let runtime = EntityRuntime::new(DirectoryConfig::default(), native);
    let id = EntityId::new(5);
    let admitted = runtime.admit(caller.address().into(), id, 1).await;
    assert!(matches!(admitted, Ok(())));
    let current = runtime
        .inner
        .directory
        .current_activation(&id)
        .expect("the incarnation is active");
    let stale = ActivationId::new(NonZeroU64::MAX);
    assert_ne!(current, stale);
    let inner = runtime.runtime();
    let revocation = inner.drain_activation(&id, stale);
    assert_eq!(revocation, Revocation::Gone);
    let revocation = inner.drain_activation(&id, current);
    assert_eq!(revocation, Revocation::Begun);
    let revocation = inner.drain_activation(&id, current);
    assert_eq!(revocation, Revocation::AlreadyRetiring);
    let revocation = inner.drain_activation(&id, stale);
    assert_eq!(revocation, Revocation::Gone);
    let shutdown = runtime.shutdown().await;
    assert!(matches!(shutdown, EntityShutdown::Settled { .. }));
    let revocation = runtime.runtime().drain_activation(&id, current);
    assert_eq!(revocation, Revocation::ShuttingDown);
}

#[test]
fn revocation_reports_activating_and_retiring_only_for_the_requested_incarnation() {
    let requested = ActivationId::new(NonZeroU64::MIN);
    let replacement = ActivationId::new(NonZeroU64::MAX);
    let phases = [
        LifecyclePhase::Inactive,
        LifecyclePhase::Activating,
        LifecyclePhase::Active,
        LifecyclePhase::Draining,
        LifecyclePhase::Retiring,
    ];
    for phase in phases {
        for installed in [None, Some(replacement)] {
            assert_eq!(
                revocation(TransitionEvidence::Ignored, phase, installed, requested),
                Revocation::Gone,
                "{phase:?} installed {installed:?}"
            );
        }
    }
    let exact = phases.map(|phase| {
        revocation(
            TransitionEvidence::Ignored,
            phase,
            Some(requested),
            requested,
        )
    });
    assert_eq!(
        exact,
        [
            Revocation::Gone,
            Revocation::Activating,
            Revocation::Gone,
            Revocation::AlreadyRetiring,
            Revocation::AlreadyRetiring,
        ]
    );
    for edge in [LifecycleEdge::BeginDrain, LifecycleEdge::Revoke] {
        assert_eq!(
            revocation(
                TransitionEvidence::Traversed(edge),
                LifecyclePhase::Retiring,
                Some(requested),
                requested,
            ),
            Revocation::Begun
        );
    }
}
