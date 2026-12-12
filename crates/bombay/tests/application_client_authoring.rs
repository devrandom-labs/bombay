//! Application clients and senders keep affine receiving and target authority.

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn root_clients_preserve_authority_and_protocol_denials() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/application_client_receiver_is_affine.rs");
    cases.compile_fail("tests/compile/fail/application_sender_has_no_receive.rs");
    cases.compile_fail("tests/compile/fail/application_client_has_no_lifecycle.rs");
    cases.compile_fail("tests/compile/fail/application_client_wrong_root_message.rs");
    cases.compile_fail("tests/compile/fail/application_client_forged_root.rs");
    cases.compile_fail("tests/compile/fail/application_sender_requires_target_capability.rs");
    cases.compile_fail("tests/compile/fail/application_client_wrong_selected_message.rs");
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn application_shutdown_requires_its_original_event_capability() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/application_shutdown_has_no_lane.rs");
}
