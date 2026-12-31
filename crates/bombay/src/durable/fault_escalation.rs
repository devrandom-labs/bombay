//! Store fault classification, escalation policy and the per-family latch.

use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use mnesis_store::{ErrorProvenance, StoreError};
use tokio::sync::{mpsc, watch};

/// What a hosted store's entry does when the store reports a storage fault.
///
/// A rejected write, a version conflict, and a call the store proves it did not
/// apply are answers, not faults: none of them escalates.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StoreFaultEscalation {
    /// Return the typed error only to the caller that observed it (default).
    #[default]
    ReturnErrorOnly,
    /// Atomically mark the store family poisoned, withdraw remote mesh
    /// advertisements, latch [`StopHandle`](crate::StopHandle), and surface
    /// [`ShutdownError::Unclean`](crate::ShutdownError::Unclean) on shutdown.
    FailClosedShutdown,
}

impl StoreFaultEscalation {
    /// The rule for one request that touches entries under both policies:
    /// [`Self::FailClosedShutdown`] if either is.
    #[must_use]
    pub const fn strictest(self, other: Self) -> Self {
        match (self, other) {
            (Self::ReturnErrorOnly, Self::ReturnErrorOnly) => Self::ReturnErrorOnly,
            _ => Self::FailClosedShutdown,
        }
    }
}

/// What reporting a storage fault did.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultReaction {
    /// The error is returned to its caller; the family keeps serving.
    Returned,
    /// The family is poisoned and the application is stopping.
    Escalated,
}

/// What a caller does about a bare store error.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StoreAnswer {
    /// The store proves nothing was applied. The same call may be repeated.
    Repeat,
    /// Storage failed, or it is unknown what the call did.
    Fault,
}

/// Judge a store error by its own provenance.
///
/// Every call that returns the bare store error is classified here and nowhere else.
pub(crate) fn classify(cause: &impl StoreError) -> StoreAnswer {
    match cause.provenance() {
        ErrorProvenance::NotApplied => StoreAnswer::Repeat,
        ErrorProvenance::Store => StoreAnswer::Fault,
    }
}

/// Lock-free fault latch shared by every entry on one [`ConfiguredStore`](super::ConfiguredStore).
///
/// The policy belongs to each report; the latch belongs to the store family.
#[derive(Debug)]
pub(crate) struct StoreFaultMonitor {
    default: StoreFaultEscalation,
    poisoned: AtomicBool,
    stop_flag: OnceLock<Arc<AtomicBool>>,
    stop_tx: OnceLock<watch::Sender<bool>>,
    app_fault_flag: OnceLock<Arc<AtomicBool>>,
    mesh_withdraw_tx: OnceLock<mpsc::Sender<()>>,
}

impl StoreFaultMonitor {
    pub(crate) const fn new(default: StoreFaultEscalation) -> Self {
        Self {
            default,
            poisoned: AtomicBool::new(false),
            stop_flag: OnceLock::new(),
            stop_tx: OnceLock::new(),
            app_fault_flag: OnceLock::new(),
            mesh_withdraw_tx: OnceLock::new(),
        }
    }

    /// The policy of an entry that sets none of its own.
    pub(crate) const fn default_policy(&self) -> StoreFaultEscalation {
        self.default
    }

    pub(crate) fn attach_app_custody(
        &self,
        stop_flag: &Arc<AtomicBool>,
        stop_tx: &watch::Sender<bool>,
        app_fault_flag: &Arc<AtomicBool>,
        mesh_withdraw_tx: Option<&mpsc::Sender<()>>,
    ) {
        let _already_stop_flag = self.stop_flag.set(Arc::clone(stop_flag));
        let _already_stop = self.stop_tx.set(stop_tx.clone());
        let _already_flag = self.app_fault_flag.set(Arc::clone(app_fault_flag));
        if let Some(withdraw) = mesh_withdraw_tx {
            let _already_withdraw = self.mesh_withdraw_tx.set(withdraw.clone());
        }
    }

    /// Whether any entry of this family has escalated.
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Report a storage fault seen under `policy`.
    pub(crate) fn report(&self, policy: StoreFaultEscalation) -> FaultReaction {
        if policy == StoreFaultEscalation::ReturnErrorOnly {
            return FaultReaction::Returned;
        }
        let first = !self.poisoned.swap(true, Ordering::AcqRel);
        if first {
            self.stop_application();
        }
        FaultReaction::Escalated
    }

    fn stop_application(&self) {
        if let Some(flag) = self.app_fault_flag.get() {
            flag.store(true, Ordering::Release);
        }
        if let Some(withdraw) = self.mesh_withdraw_tx.get() {
            let _full_or_closed = withdraw.try_send(());
        }
        if let Some(stop_flag) = self.stop_flag.get() {
            stop_flag.store(true, Ordering::Release);
        }
        if let Some(stop_tx) = self.stop_tx.get() {
            stop_tx.send_replace(true);
        }
    }
}
