//! Portable conformance verification for Bombay's native durable storage and
//! runtime laws (`#510`) across `InMemoryStore` and disk-backed `FjallStore`
//! (both positive runs and all 15 single-defect fault inversions) in debug and
//! `--release` builds.
#![cfg(all(feature = "conformance", feature = "durable"))]

use core::convert::Infallible;
use core::future::{Future, ready};
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bombay::testing::conformance::durable::{
    DurableConformanceFailure, DurableFixture, DurableInstance, DurableLaw, FaultMode,
    FaultyDurableFixture, SharedPolicyInbox, run_durable_conformance, run_durable_law,
};
use bombay_durable_drivers::fjall::{FjallError, FjallStore};
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use parking_lot::Mutex;

// =============================================================================
// In-Memory Reference Fixture (SharedPolicyInbox<InMemoryStore>)
// =============================================================================

struct InMemoryInstance {
    store: SharedPolicyInbox<InMemoryStore>,
}

impl DurableInstance for InMemoryInstance {
    type Backend = SharedPolicyInbox<InMemoryStore>;
    type Error = Infallible;

    fn open(&self) -> impl Future<Output = Result<Self::Backend, Self::Error>> + Send {
        ready(Ok(self.store.clone()))
    }
}

struct InMemoryFixture;

impl DurableFixture for InMemoryFixture {
    type Instance = InMemoryInstance;
    type Error = Infallible;

    fn instance(&self) -> impl Future<Output = Result<Self::Instance, Self::Error>> + Send {
        ready(Ok(InMemoryInstance {
            store: SharedPolicyInbox::new(InMemoryStore::new()),
        }))
    }
}

// =============================================================================
// Disk-Backed Reference Fixture (FjallStore with explicit async close())
// =============================================================================

#[derive(Debug, thiserror::Error)]
enum FjallFixtureError {
    #[error("failed to create temporary Fjall directory")]
    Io(#[source] io::Error),
    #[error("Fjall store operation failed")]
    Fjall(#[source] Box<FjallError>),
    #[error("Fjall instance is already open; close() must complete before reopening")]
    AlreadyOpen,
}

struct FjallInstance {
    dir: Box<dyn AsRef<Path> + Send + Sync>,
    active: Mutex<Option<FjallStore>>,
}

impl DurableInstance for FjallInstance {
    type Backend = FjallStore;
    type Error = FjallFixtureError;

    fn open(&self) -> impl Future<Output = Result<Self::Backend, Self::Error>> + Send {
        let result = (|| {
            let mut active = self.active.lock();
            if active.is_some() {
                return Err(FjallFixtureError::AlreadyOpen);
            }
            let store = FjallStore::builder((*self.dir).as_ref())
                .open()
                .map_err(|err| FjallFixtureError::Fjall(Box::new(err)))?;
            let handle = store.clone();
            *active = Some(store);
            Ok(handle)
        })();
        ready(result)
    }

    async fn close(&self) -> Result<(), Self::Error> {
        let store = self.active.lock().take();
        if let Some(store) = store {
            store
                .close()
                .await
                .map_err(|err| FjallFixtureError::Fjall(Box::new(err)))?;
        }
        Ok(())
    }
}

struct FjallFixture;

impl DurableFixture for FjallFixture {
    type Instance = FjallInstance;
    type Error = FjallFixtureError;

    fn instance(&self) -> impl Future<Output = Result<Self::Instance, Self::Error>> + Send {
        let result = tempdir()
            .map_err(FjallFixtureError::Io)
            .map(|dir| FjallInstance {
                dir: Box::new(dir),
                active: Mutex::new(None),
            });
        ready(result)
    }
}

// =============================================================================
// Positive Conformance Suite Runs
// =============================================================================

#[tokio::test]
async fn in_memory_store_passes_all_twelve_durable_conformance_laws() {
    let report = run_durable_conformance(&InMemoryFixture)
        .await
        .expect("InMemoryStore must pass all 12 durable conformance laws");
    assert_eq!(report.len(), DurableLaw::ALL.len());
    assert!(!report.is_empty());
    assert_eq!(report.verified(), &DurableLaw::ALL);
}

#[tokio::test]
async fn fjall_disk_store_passes_all_twelve_durable_conformance_laws() {
    let report = run_durable_conformance(&FjallFixture)
        .await
        .expect("FjallStore must pass all 12 durable conformance laws");
    assert_eq!(report.len(), DurableLaw::ALL.len());
    assert!(!report.is_empty());
    assert_eq!(report.verified(), &DurableLaw::ALL);
}

#[tokio::test]
async fn run_durable_law_executes_every_law_independently_on_in_memory_and_fjall() {
    for law in DurableLaw::ALL {
        run_durable_law(&InMemoryFixture, law)
            .await
            .unwrap_or_else(|err| panic!("InMemoryStore failed {law}: {err}"));
        run_durable_law(&FjallFixture, law)
            .await
            .unwrap_or_else(|err| panic!("FjallStore failed {law}: {err}"));
    }
}

#[test]
fn durable_law_codes_are_unique_and_match_canonical_identifiers() {
    let codes: Vec<&str> = DurableLaw::ALL.iter().map(|law| law.code()).collect();
    assert_eq!(
        codes,
        vec![
            "DUR-05", "DUR-07", "DUR-09", "DUR-10", "DUR-13", "DUR-17", "DUR-18", "OUT-01",
            "OUT-04", "OUT-05", "REM-02", "PLACE-07",
        ]
    );
    for law in DurableLaw::ALL {
        assert_eq!(law.to_string(), law.code());
    }
}

// =============================================================================
// Fault-Injected Negative Conformance Suite (15 FaultModes x 2 Backends)
// =============================================================================

fn assert_semantic_conformance_rejection<
    SetupError: core::fmt::Debug,
    StoreError: core::fmt::Debug,
>(
    backend_name: &str,
    fault: FaultMode,
    failure: &DurableConformanceFailure<SetupError, StoreError>,
) {
    assert!(
        matches!(
            failure,
            DurableConformanceFailure::UnexpectedOutcome { .. }
                | DurableConformanceFailure::InvariantViolated { .. }
        ),
        "{backend_name} with {fault:?} failed with non-behavioral error instead of a law violation: {failure:?}"
    );
}

#[test]
fn fault_modes_are_distinct_and_cover_all_twelve_durable_laws() {
    let mut covered_laws = BTreeSet::new();
    let mut seen_faults = BTreeSet::new();
    for fault in FaultMode::ALL {
        assert!(
            seen_faults.insert(format!("{fault:?}")),
            "duplicate fault mode entry: {fault:?}"
        );
        let targeted = fault.targeted_laws();
        assert!(
            !targeted.is_empty(),
            "fault mode {fault:?} must target at least one DurableLaw"
        );
        for &law in targeted {
            covered_laws.insert(law);
        }
    }
    let all_laws: BTreeSet<DurableLaw> = DurableLaw::ALL.into_iter().collect();
    assert_eq!(
        covered_laws, all_laws,
        "FaultMode::ALL must cover every DurableLaw"
    );
}

#[tokio::test]
async fn every_fault_mode_fails_its_targeted_laws_on_in_memory_store() {
    let base = Arc::new(InMemoryFixture);
    for fault in FaultMode::ALL {
        let faulty = FaultyDurableFixture::new(Arc::clone(&base), fault);
        assert_eq!(faulty.fault(), fault);
        for &law in fault.targeted_laws() {
            let err = run_durable_law(&faulty, law)
                .await
                .expect_err("fault-injected InMemoryStore must fail its targeted law");
            assert_eq!(
                err.law, law,
                "InMemoryStore fault {fault:?} tagged wrong law"
            );
            assert_semantic_conformance_rejection("InMemoryStore", fault, err.failure.as_ref());
        }
        let suite_err = run_durable_conformance(&faulty)
            .await
            .expect_err("fault-injected InMemoryStore must fail run_durable_conformance");
        assert_semantic_conformance_rejection("InMemoryStore", fault, suite_err.failure.as_ref());
    }
}

#[tokio::test]
async fn every_fault_mode_fails_its_targeted_laws_on_fjall_disk_store() {
    let base = Arc::new(FjallFixture);
    for fault in FaultMode::ALL {
        let faulty = FaultyDurableFixture::new(Arc::clone(&base), fault);
        assert_eq!(faulty.fault(), fault);
        for &law in fault.targeted_laws() {
            let err = run_durable_law(&faulty, law)
                .await
                .expect_err("fault-injected FjallStore must fail its targeted law");
            assert_eq!(err.law, law, "FjallStore fault {fault:?} tagged wrong law");
            assert_semantic_conformance_rejection("FjallStore", fault, err.failure.as_ref());
        }
        let suite_err = run_durable_conformance(&faulty)
            .await
            .expect_err("fault-injected FjallStore must fail run_durable_conformance");
        assert_semantic_conformance_rejection("FjallStore", fault, suite_err.failure.as_ref());
    }
}
