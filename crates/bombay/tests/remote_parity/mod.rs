//! Shared `SIM-09` parity suite executing identical declarative remote
//! acceptance scenarios over [`crate::sim::ClusterSimulator`] and genuine
//! separate OS binaries over mutual-TLS Zenoh.

mod campaign;
#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;
mod peer;
mod scenario;
mod sim_runner;
mod zenoh_runner;

use std::panic::{AssertUnwindSafe, catch_unwind};

use scenario::{
    CallSettlement, IsolationDomain, ParityCase, ParityRunner, ParityTranscript,
    RuntimeEpochTransition, assert_parity_equivalence, expected_for,
};
use sim_runner::SimRunner;
use zenoh_runner::ZenohBinaryRunner;

fn run_parity_case(case: ParityCase) {
    let sim = SimRunner.execute(case);
    let zenoh = ZenohBinaryRunner.execute(case);
    assert_parity_equivalence(&sim, &zenoh, std::process::id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "spawned by ZenohBinaryRunner as an isolated OS peer process"]
async fn zenoh_parity_peer() {
    peer::run_from_env().await;
}

#[test]
fn parity_authorized_round_trip() {
    run_parity_case(ParityCase::AuthorizedRoundTrip);
}

#[test]
fn parity_authenticated_denial_preserves_state() {
    run_parity_case(ParityCase::AuthenticatedDenialPreservesState);
}

#[test]
fn parity_forged_proof_yields_uncertain_and_no_mutation() {
    run_parity_case(ParityCase::ForgedProofYieldsUncertainAndNoMutation);
}

#[test]
fn parity_volatile_restart_advances_runtime_and_fences_stale_traffic() {
    run_parity_case(ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic);
}

#[test]
fn parity_authorized_stop_and_denied_stop_with_sibling_progress() {
    run_parity_case(ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress);
}

#[test]
fn parity_lost_link_yields_uncertain_and_preserves_custody() {
    run_parity_case(ParityCase::LostLinkYieldsUncertainAndPreservesCustody);
}

#[test]
fn parity_saturated_shutdown_and_stale_replay_isolation() {
    run_parity_case(ParityCase::SaturatedShutdownAndStaleReplayIsolation);
}

fn assert_oracle_rejects(
    sim: &ParityTranscript,
    zenoh: &ParityTranscript,
    orchestrator_pid: u32,
    message: &str,
) {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        assert_parity_equivalence(sim, zenoh, orchestrator_pid);
    }));
    assert!(outcome.is_err(), "{message}");
}

#[test]
fn parity_oracle_rejects_mismatched_settlement_and_shared_pid_shortcut() {
    let case = ParityCase::AuthorizedRoundTrip;
    let baseline = expected_for(case);
    let orchestrator_pid = 4_200;
    let valid_sim = ParityTranscript {
        case,
        settlements: baseline.settlements.clone(),
        host_counter_after: baseline.host_counter_after,
        sibling_counter_after: baseline.sibling_counter_after,
        runtime_transition: baseline.runtime_transition,
        isolation: IsolationDomain::DeterministicSim,
    };
    let valid_zenoh = ParityTranscript {
        case,
        settlements: baseline.settlements,
        host_counter_after: baseline.host_counter_after,
        sibling_counter_after: baseline.sibling_counter_after,
        runtime_transition: baseline.runtime_transition,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: 4_201,
            host_pid: 4_202,
        },
    };
    assert_parity_equivalence(&valid_sim, &valid_zenoh, orchestrator_pid);

    let mut wrong_settlement = valid_zenoh.clone();
    wrong_settlement.settlements[0] = CallSettlement::Uncertain;
    assert_oracle_rejects(
        &valid_sim,
        &wrong_settlement,
        orchestrator_pid,
        "parity oracle must fail on mismatched settlements",
    );

    let mut wrong_counter = valid_zenoh.clone();
    wrong_counter.host_counter_after = 99;
    assert_oracle_rejects(
        &valid_sim,
        &wrong_counter,
        orchestrator_pid,
        "parity oracle must fail on mismatched host state",
    );

    let mut wrong_transition = valid_zenoh.clone();
    wrong_transition.runtime_transition = RuntimeEpochTransition::Advanced;
    assert_oracle_rejects(
        &valid_sim,
        &wrong_transition,
        orchestrator_pid,
        "parity oracle must fail on mismatched runtime transition",
    );

    let shared_peer_pids = ParityTranscript {
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: 5_001,
            host_pid: 5_001,
        },
        ..valid_zenoh.clone()
    };
    assert_oracle_rejects(
        &valid_sim,
        &shared_peer_pids,
        orchestrator_pid,
        "parity oracle must reject caller_pid == host_pid",
    );

    let caller_is_orchestrator = ParityTranscript {
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: orchestrator_pid,
            host_pid: 5_002,
        },
        ..valid_zenoh.clone()
    };
    assert_oracle_rejects(
        &valid_sim,
        &caller_is_orchestrator,
        orchestrator_pid,
        "parity oracle must reject caller_pid == orchestrator_pid",
    );

    let host_is_orchestrator = ParityTranscript {
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: 5_001,
            host_pid: orchestrator_pid,
        },
        ..valid_zenoh.clone()
    };
    assert_oracle_rejects(
        &valid_sim,
        &host_is_orchestrator,
        orchestrator_pid,
        "parity oracle must reject host_pid == orchestrator_pid",
    );

    let fake_zenoh_isolation = ParityTranscript {
        isolation: IsolationDomain::DeterministicSim,
        ..valid_zenoh
    };
    assert_oracle_rejects(
        &valid_sim,
        &fake_zenoh_isolation,
        orchestrator_pid,
        "parity oracle must reject DeterministicSim on Zenoh transcript",
    );

    assert_eq!(ParityCase::ALL.len(), 7);
}
