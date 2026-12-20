//! Fail-closed store fault escalation policy and latch monitor (`B5`).

use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::{mpsc, watch};

/// Node-wide reaction when a hosted durable store encounters a fatal corruption
/// or persistence fault (distinct from normal optimistic `VersionConflict` or
/// domain `Decision::Rejected`, `B5`).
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

/// Lock-free fault monitor shared by all aggregates on one [`ConfiguredStore`](super::ConfiguredStore).
#[derive(Debug)]
pub(crate) struct StoreFaultMonitor {
    policy: StoreFaultEscalation,
    poisoned: AtomicBool,
    stop_tx: OnceLock<watch::Sender<bool>>,
    app_fault_flag: OnceLock<Arc<AtomicBool>>,
    mesh_withdraw_tx: OnceLock<mpsc::UnboundedSender<()>>,
}

impl StoreFaultMonitor {
    pub(crate) const fn new(policy: StoreFaultEscalation) -> Self {
        Self {
            policy,
            poisoned: AtomicBool::new(false),
            stop_tx: OnceLock::new(),
            app_fault_flag: OnceLock::new(),
            mesh_withdraw_tx: OnceLock::new(),
        }
    }

    pub(crate) const fn policy(&self) -> StoreFaultEscalation {
        self.policy
    }

    pub(crate) fn attach_app_custody(
        &self,
        stop_tx: &watch::Sender<bool>,
        app_fault_flag: &Arc<AtomicBool>,
        mesh_withdraw_tx: Option<&mpsc::UnboundedSender<()>>,
    ) {
        let _already_stop = self.stop_tx.set(stop_tx.clone());
        let _already_flag = self.app_fault_flag.set(Arc::clone(app_fault_flag));
        if let Some(withdraw) = mesh_withdraw_tx {
            let _already_withdraw = self.mesh_withdraw_tx.set(withdraw.clone());
        }
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.policy == StoreFaultEscalation::FailClosedShutdown
            && self.poisoned.load(Ordering::Acquire)
    }

    /// Escalate a fatal persistence or corruption fault according to [`Self::policy`].
    pub(crate) fn escalate_fatal_fault(&self) {
        if self.policy != StoreFaultEscalation::FailClosedShutdown {
            return;
        }
        let was_poisoned = self.poisoned.swap(true, Ordering::AcqRel);
        if was_poisoned {
            return;
        }
        if let Some(flag) = self.app_fault_flag.get() {
            flag.store(true, Ordering::Release);
        }
        if let Some(withdraw) = self.mesh_withdraw_tx.get() {
            let _closed = withdraw.send(());
        }
        if let Some(stop_tx) = self.stop_tx.get() {
            stop_tx.send_replace(true);
        }
    }
}
