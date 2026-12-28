//! Portable conformance verification for Bombay's native durable storage and
//! runtime laws (`#510`) across `InMemoryStore` and disk-backed `FjallStore`
//! (both positive runs and all 17 single-defect fault inversions) in debug and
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
    FaultyDurableFixture, FaultyPolicyInbox, run_durable_conformance, run_durable_law,
};
use bombay_durable_drivers::fjall::{FjallError, FjallStore};
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use mnesis::Version;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandOutcome, GuardedCommit,
    GuardedWrite, PolicyInbox,
};
use mnesis_store::{Payload, PendingBatch, SchemaVersion, Store, StreamKey, pending_envelope};
use parking_lot::Mutex;

// =============================================================================
// In-Memory Reference Fixture (one shared InMemoryStore)
// =============================================================================

struct InMemoryInstance {
    store: Store<InMemoryStore>,
}

impl DurableInstance for InMemoryInstance {
    type Backend = InMemoryStore;
    type Error = Infallible;

    fn open(&self) -> impl Future<Output = Result<Store<Self::Backend>, Self::Error>> + Send {
        ready(Ok(self.store.clone()))
    }
}

struct InMemoryFixture;

impl DurableFixture for InMemoryFixture {
    type Instance = InMemoryInstance;
    type Error = Infallible;

    fn instance(&self) -> impl Future<Output = Result<Self::Instance, Self::Error>> + Send {
        ready(Ok(InMemoryInstance {
            store: Store::new(InMemoryStore::new()),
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

    fn open(&self) -> impl Future<Output = Result<Store<Self::Backend>, Self::Error>> + Send {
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
            Ok(Store::new(handle))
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
async fn in_memory_store_passes_all_sixteen_durable_conformance_laws() {
    let report = run_durable_conformance(&InMemoryFixture)
        .await
        .expect("InMemoryStore must pass all 16 durable conformance laws");
    assert_eq!(report.len(), DurableLaw::ALL.len());
    assert!(!report.is_empty());
    assert_eq!(report.verified(), &DurableLaw::ALL);
}

#[tokio::test]
async fn fjall_disk_store_passes_all_sixteen_durable_conformance_laws() {
    let report = run_durable_conformance(&FjallFixture)
        .await
        .expect("FjallStore must pass all 16 durable conformance laws");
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
            "DUR-05", "DUR-07", "DUR-09", "DUR-10", "DUR-13", "DUR-17", "DUR-18", "JOB-01",
            "JOB-02", "JOB-03", "JOB-04", "JOB-05", "JOB-06", "JOB-07", "JOB-08", "PLACE-07",
        ]
    );
    for law in DurableLaw::ALL {
        assert_eq!(law.to_string(), law.code());
    }
}

// =============================================================================
// Fault-Injected Negative Conformance Suite (17 FaultModes x 2 Backends)
// =============================================================================

enum ExpectedRejection {
    UnexpectedOutcome {
        expected_substr: &'static str,
        observed_substr: &'static str,
    },
    InvariantViolated {
        detail_substr: &'static str,
    },
}

#[expect(
    clippy::too_many_lines,
    reason = "one row for each fault and the law that must catch it"
)]
fn expected_rejection(fault: FaultMode, law: DurableLaw) -> ExpectedRejection {
    match (fault, law) {
        (FaultMode::SplitReceiptDropEvents, DurableLaw::Dur05AtomicBatch) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "DUR-05",
                observed_substr: "ReceiptMismatch",
            }
        }
        (FaultMode::PartialBatchDropTailEvent, DurableLaw::Dur05AtomicBatch) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "DUR-05 expected exact stream versions [1, 2]",
            }
        }
        (FaultMode::SplitEventsDropReceipt, DurableLaw::Dur05AtomicBatch) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "Some(Recorded",
                observed_substr: "None",
            }
        }
        (
            FaultMode::DuplicateWriteOnRetry,
            DurableLaw::Dur05AtomicBatch | DurableLaw::Dur07ConflictAndUncertainty,
        ) => ExpectedRejection::UnexpectedOutcome {
            expected_substr: "CommandCommit::Replayed",
            observed_substr: "GuardedCommit::Committed",
        },
        (FaultMode::IgnoreFingerprintMismatch, DurableLaw::Dur07ConflictAndUncertainty) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "FingerprintMismatch",
                observed_substr: "CommandLookup::Recorded",
            }
        }
        (FaultMode::VolatileReopen, DurableLaw::Dur09CrashReopenRecovery) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "DUR-09",
            }
        }
        (FaultMode::MaskFutureSchema, DurableLaw::Dur10SchemaUpcastAndQuarantine) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "Quarantined",
                observed_substr: "AccountState",
            }
        }
        (
            FaultMode::AcceptStaleEpoch,
            DurableLaw::Dur13StaleEpochFencing | DurableLaw::Place07AssignedEpochFencing,
        ) => ExpectedRejection::UnexpectedOutcome {
            expected_substr: "StaleAuthority",
            observed_substr: "GuardedCommit::Committed",
        },
        (FaultMode::DropLatestEventOnRehydrate, DurableLaw::Dur17SnapshotAndWakeSurvival) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "DUR-17 cold state mismatch",
            }
        }
        (FaultMode::LaggingReadAfterCommit, DurableLaw::Dur18PostCommitReadYourWrites) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "DUR-18 warm state",
                observed_substr: "Regressed",
            }
        }
        (FaultMode::OmitLatestFromReadAll, DurableLaw::Dur18PostCommitReadYourWrites) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "DUR-18 read_all(None) omitted committed event",
            }
        }
        (FaultMode::DropJobRowsFromCheckpointCommit, DurableLaw::Job01AtomicEnqueue) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "JOB-01 expected 2 job rows, observed 0",
            }
        }
        (FaultMode::DropJobRowsFromCheckpointCommit, DurableLaw::Job02AtomicScheduleAndCancel) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "JOB-02 expected 1 job rows, observed 0",
            }
        }
        (FaultMode::DropJobClaimWrite, DurableLaw::Job04CrashSafeClaims) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "JobPhase::Running under the claim that started the attempt",
                observed_substr: "Scheduled",
            }
        }
        (FaultMode::SkipJobDeliveryDedup, DurableLaw::Job05RecipientDeduplication) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "Handled::Recorded on warm duplicate",
                observed_substr: "Decided",
            }
        }
        (
            FaultMode::IgnoreRowRevision,
            DurableLaw::Job03LapsedClaimIsRunOnce
            | DurableLaw::Job04CrashSafeClaims
            | DurableLaw::Job06RetryBudgetAndDiscard,
        ) => ExpectedRejection::UnexpectedOutcome {
            expected_substr: "TableRejection::Conflict for a superseded job row revision",
            observed_substr: "Committed at revision",
        },
        (FaultMode::ReportIntakeCaughtUp, DurableLaw::Job07SupersededSelfJobRefused) => {
            ExpectedRejection::UnexpectedOutcome {
                expected_substr: "JobRefusal::IntakeBehind",
                observed_substr: "Decided",
            }
        }
        (FaultMode::ExpiryExclusive, DurableLaw::Job08MissedOccurrences) => {
            ExpectedRejection::InvariantViolated {
                detail_substr: "JOB-08 expected 2 rows due at their own instant, observed 0",
            }
        }
        other => panic!("unexpected (FaultMode, DurableLaw) pair: {other:?}"),
    }
}

fn assert_targeted_conformance_rejection<
    SetupError: core::fmt::Debug,
    StoreError: core::fmt::Debug,
>(
    backend_name: &str,
    fault: FaultMode,
    law: DurableLaw,
    failure: &DurableConformanceFailure<SetupError, StoreError>,
) {
    match (expected_rejection(fault, law), failure) {
        (
            ExpectedRejection::UnexpectedOutcome {
                expected_substr,
                observed_substr,
            },
            DurableConformanceFailure::UnexpectedOutcome { expected, observed },
        ) => {
            assert!(
                expected.contains(expected_substr) && observed.contains(observed_substr),
                "{backend_name} {fault:?}/{law}: expected ({expected_substr:?}, {observed_substr:?}), got expected={expected:?} observed={observed:?}"
            );
        }
        (
            ExpectedRejection::InvariantViolated { detail_substr },
            DurableConformanceFailure::InvariantViolated { detail },
        ) => {
            assert!(
                detail.contains(detail_substr),
                "{backend_name} {fault:?}/{law}: expected detail containing {detail_substr:?}, got {detail:?}"
            );
        }
        (_, other) => {
            panic!("{backend_name} {fault:?}/{law}: failed with unexpected variant {other:?}")
        }
    }
}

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
fn fault_modes_are_distinct_and_cover_all_sixteen_durable_laws() {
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
async fn duplicate_write_on_retry_rekeys_ordinary_command_and_preserves_fingerprint_check() {
    let faulty = FaultyPolicyInbox::new(
        Store::new(InMemoryStore::new()),
        FaultMode::DuplicateWriteOnRetry,
    );
    let stream = StreamKey::from_slice(b"direct-dup-rekey-test");
    let AuthorityChange::Advanced(epoch) = faulty
        .transfer_authority(&stream, None)
        .await
        .expect("transfer authority")
    else {
        panic!("expected initial authority advancement");
    };

    let mut id = [0u8; 32];
    id[8] = 1;
    id[31] = 2; // ordinary command: id[0] == 0x00 and (id[31] & 1) == 0
    let key = CommandKey {
        id,
        fingerprint: [0xAB; 32],
    };
    let outcome = CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(b"ok".as_slice().into()).expect("payload"),
    };

    let env1 = pending_envelope(Version::INITIAL)
        .event_type("Credited")
        .payload(b"{}".as_slice())
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .expect("env1");
    let first = faulty
        .commit_guarded(
            &stream,
            None,
            GuardedWrite {
                key,
                epoch,
                expected: None,
                events: Some(PendingBatch::of(&env1)),
                record: Some(outcome.clone()),
            },
        )
        .await
        .expect("first commit");
    assert!(matches!(
        first,
        GuardedCommit::Checked(CommandCommit::Committed(_))
    ));

    let v2 = Version::INITIAL.next().expect("v2");
    let env2 = pending_envelope(v2)
        .event_type("Credited")
        .payload(b"{}".as_slice())
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .expect("env2");
    let retry = faulty
        .commit_guarded(
            &stream,
            None,
            GuardedWrite {
                key,
                epoch,
                expected: Some(Version::INITIAL),
                events: Some(PendingBatch::of(&env2)),
                record: Some(outcome.clone()),
            },
        )
        .await
        .expect("retry commit");
    assert!(
        matches!(retry, GuardedCommit::Checked(CommandCommit::Committed(_))),
        "DuplicateWriteOnRetry must re-key exact seen ordinary key and double-apply"
    );

    let wrong_fp_key = CommandKey {
        id,
        fingerprint: [0xCD; 32],
    };
    let mismatch = faulty
        .commit_guarded(
            &stream,
            None,
            GuardedWrite {
                key: wrong_fp_key,
                epoch,
                expected: Some(v2),
                events: None,
                record: Some(outcome),
            },
        )
        .await
        .expect("wrong fingerprint commit");
    assert!(
        matches!(
            mismatch,
            GuardedCommit::Checked(CommandCommit::FingerprintMismatch)
        ),
        "DuplicateWriteOnRetry must still preserve FingerprintMismatch on altered payloads"
    );
}

#[tokio::test]
async fn every_fault_mode_fails_its_targeted_laws_on_in_memory_store() {
    let base = Arc::new(InMemoryFixture);
    for fault in FaultMode::ALL {
        let faulty = FaultyDurableFixture::new(Arc::clone(&base), fault);
        assert_eq!(faulty.fault(), fault);
        for &law in fault.targeted_laws() {
            let Err(err) = run_durable_law(&faulty, law).await else {
                panic!("InMemoryStore with {fault:?} must fail {law:?}");
            };
            assert_eq!(
                err.law, law,
                "InMemoryStore fault {fault:?} tagged wrong law"
            );
            assert_targeted_conformance_rejection(
                "InMemoryStore",
                fault,
                law,
                err.failure.as_ref(),
            );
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
            let Err(err) = run_durable_law(&faulty, law).await else {
                panic!("FjallStore with {fault:?} must fail {law:?}");
            };
            assert_eq!(err.law, law, "FjallStore fault {fault:?} tagged wrong law");
            assert_targeted_conformance_rejection("FjallStore", fault, law, err.failure.as_ref());
        }
        let suite_err = run_durable_conformance(&faulty)
            .await
            .expect_err("fault-injected FjallStore must fail run_durable_conformance");
        assert_semantic_conformance_rejection("FjallStore", fault, suite_err.failure.as_ref());
    }
}
