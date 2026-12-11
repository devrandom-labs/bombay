#![cfg(feature = "remote")]

use bombay::remote::{ClientLimits, ExportError, ExportLimits, ReceivedPair, RefusalRetention};
use std::error::Error;
use std::io;
use std::ptr;
use std::sync::Arc;

#[test]
fn remote_presets_select_explicit_counts_and_refusal_disposition() {
    let client = ClientLimits::standard();
    assert_eq!(ClientLimits::default(), client);
    assert_eq!(client.concurrent_requests.get(), 1);
    assert_eq!(client.retained_requests.get(), 4);
    assert_eq!(client.retained_responses.get(), 1);

    let export = ExportLimits::standard();
    assert_eq!(ExportLimits::default(), export);
    assert_eq!(export.queued_queries.get(), 3);
    assert_eq!(export.retained_queries.get(), 3);
    assert_eq!(export.retained_requests.get(), 3);
    assert_eq!(export.diagnostics.get(), 3);
    assert_eq!(export.refusals, RefusalRetention::Discharge);
}

#[test]
fn received_pair_debug_redacts_both_buffers() {
    let received = ReceivedPair {
        protected: Box::new([5, 13]),
        proof: Box::new([17, 19, 23]),
    };
    assert_eq!(format!("{received:?}"), "ReceivedPair { .. }");
}

#[test]
fn withdrawal_failure_keeps_its_source_out_of_display() {
    let cause = Box::new(io::Error::other("private native withdrawal detail"));
    let original = ptr::from_ref(cause.as_ref());
    let failure = Arc::new(ExportError::Withdrawal { cause });
    assert_eq!(failure.to_string(), "network withdrawal was refused");
    assert_eq!(
        format!("{failure:?}"),
        "ExportError(network withdrawal was refused)"
    );
    let source = failure
        .source()
        .expect("the actual native cause remains available");
    assert!(ptr::eq(
        source.downcast_ref::<io::Error>().unwrap(),
        original
    ));
    assert_eq!(source.to_string(), "private native withdrawal detail");
}

#[test]
fn transport_is_private() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/remote_configuration.rs");
    cases.compile_fail("tests/compile/fail/remote_query.rs");
}

#[test]
fn client_limits_require_response_capacity() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/compile/pass/client_limits.rs");
    cases.compile_fail("tests/compile/fail/client_limits_require_responses.rs");
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn remote_operations_require_verification_and_typed_completion() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/compile/pass/remote_client_policies.rs");
    cases.pass("tests/compile/pass/remote_export_policies.rs");
    cases.compile_fail("tests/compile/fail/remote_client_requires_verification.rs");
    cases.compile_fail("tests/compile/fail/remote_export_requires_verification.rs");
    cases.compile_fail("tests/compile/fail/remote_client_requires_completion.rs");
    cases.compile_fail("tests/compile/fail/remote_client_requires_interpretation.rs");
    cases.compile_fail("tests/compile/fail/remote_export_requires_declaration.rs");
    cases.compile_fail("tests/compile/fail/remote_export_withdrawal_reuse.rs");
}
