//! Positive portable conformance verification for Bombay's native durable
//! storage and runtime laws (`#510` Step 1) across `InMemoryStore` and
//! disk-backed `FjallStore` in debug and `--release` builds.
#![cfg(all(feature = "conformance", feature = "durable"))]

use core::convert::Infallible;
use core::future::{Future, ready};
use std::io;
use std::path::Path;
use std::sync::Arc;

use bombay::testing::conformance::durable::{
    DurableFixture, DurableInstance, DurableLaw, SharedPolicyInbox, run_durable_conformance,
    run_durable_law,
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
    let memory = Arc::new(InMemoryFixture);
    let fjall = Arc::new(FjallFixture);
    for law in DurableLaw::ALL {
        run_durable_law(memory.as_ref(), law)
            .await
            .unwrap_or_else(|err| panic!("InMemoryStore failed {law}: {err}"));
        run_durable_law(fjall.as_ref(), law)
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
