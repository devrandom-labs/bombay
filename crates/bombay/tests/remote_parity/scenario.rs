//! Declarative parity contract vocabulary and shared equivalence oracle (`SIM-09`).

use serde::{Deserialize, Serialize};

/// Closed set of remote acceptance scenarios verified identically across
/// [`crate::sim::ClusterSimulator`] and separate OS mTLS Zenoh binaries.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum ParityCase {
    AuthorizedRoundTrip,
    AuthenticatedDenialPreservesState,
    ForgedProofYieldsUncertainAndNoMutation,
    VolatileRestartAdvancesRuntimeAndFencesStaleTraffic,
    AuthorizedStopAndDeniedStopWithSiblingProgress,
    LostLinkYieldsUncertainAndPreservesCustody,
    SaturatedShutdownAndStaleReplayIsolation,
}

impl ParityCase {
    pub(super) const ALL: [Self; 7] = [
        Self::AuthorizedRoundTrip,
        Self::AuthenticatedDenialPreservesState,
        Self::ForgedProofYieldsUncertainAndNoMutation,
        Self::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic,
        Self::AuthorizedStopAndDeniedStopWithSiblingProgress,
        Self::LostLinkYieldsUncertainAndPreservesCustody,
        Self::SaturatedShutdownAndStaleReplayIsolation,
    ];
}

/// Observable caller-side outcome for one remote call in a parity scenario.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum CallSettlement {
    Completed(u64),
    Denied,
    RefusedPreSend,
    Uncertain,
}

/// Whether the target host remained in one runtime epoch or advanced across volatile restart.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum RuntimeEpochTransition {
    Stable,
    Advanced,
}

/// Execution isolation domain proving each runner used its genuine backend.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum IsolationDomain {
    DeterministicSim,
    SeparateOsBinaries { caller_pid: u32, host_pid: u32 },
}

/// Complete observable outcome recorded by one [`ParityRunner`] for one [`ParityCase`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ParityTranscript {
    pub(super) case: ParityCase,
    pub(super) settlements: Vec<CallSettlement>,
    pub(super) host_counter_after: u64,
    pub(super) sibling_counter_after: u64,
    pub(super) runtime_transition: RuntimeEpochTransition,
    pub(super) isolation: IsolationDomain,
}

/// One backend capable of executing any [`ParityCase`] to a [`ParityTranscript`].
pub(super) trait ParityRunner {
    fn execute(&self, case: ParityCase) -> ParityTranscript;
}

/// Expected semantic baseline for each [`ParityCase`], preventing two runners
/// from matching on vacuous or stubbed transcripts.
pub(super) struct CaseExpectation {
    pub(super) settlements: Vec<CallSettlement>,
    pub(super) host_counter_after: u64,
    pub(super) sibling_counter_after: u64,
    pub(super) runtime_transition: RuntimeEpochTransition,
}

pub(super) fn expected_for(case: ParityCase) -> CaseExpectation {
    match case {
        ParityCase::AuthorizedRoundTrip => CaseExpectation {
            settlements: vec![
                CallSettlement::Completed(3),
                CallSettlement::Completed(7),
                CallSettlement::Completed(2),
            ],
            host_counter_after: 7,
            sibling_counter_after: 2,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
        ParityCase::AuthenticatedDenialPreservesState => CaseExpectation {
            settlements: vec![CallSettlement::Denied, CallSettlement::Completed(5)],
            host_counter_after: 0,
            sibling_counter_after: 5,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
        ParityCase::ForgedProofYieldsUncertainAndNoMutation => CaseExpectation {
            settlements: vec![CallSettlement::Uncertain, CallSettlement::Completed(1)],
            host_counter_after: 1,
            sibling_counter_after: 0,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
        ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic => CaseExpectation {
            settlements: vec![
                CallSettlement::Completed(4),
                CallSettlement::Uncertain,
                CallSettlement::Completed(2),
            ],
            host_counter_after: 2,
            sibling_counter_after: 0,
            runtime_transition: RuntimeEpochTransition::Advanced,
        },
        ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress => CaseExpectation {
            settlements: vec![
                CallSettlement::Completed(3),
                CallSettlement::Denied,
                CallSettlement::Completed(3),
                CallSettlement::Completed(5),
            ],
            host_counter_after: 3,
            sibling_counter_after: 5,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
        ParityCase::LostLinkYieldsUncertainAndPreservesCustody => CaseExpectation {
            settlements: vec![
                CallSettlement::Completed(2),
                CallSettlement::Uncertain,
                CallSettlement::Completed(1),
            ],
            host_counter_after: 7,
            sibling_counter_after: 1,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
        ParityCase::SaturatedShutdownAndStaleReplayIsolation => CaseExpectation {
            settlements: vec![
                CallSettlement::Completed(1),
                CallSettlement::Uncertain,
                CallSettlement::Uncertain,
                CallSettlement::Uncertain,
                CallSettlement::Uncertain,
                CallSettlement::Completed(0),
            ],
            host_counter_after: 0,
            sibling_counter_after: 0,
            runtime_transition: RuntimeEpochTransition::Advanced,
        },
    }
}

fn assert_isolation_domains(
    sim: &ParityTranscript,
    zenoh: &ParityTranscript,
    orchestrator_pid: u32,
) {
    assert_eq!(
        sim.isolation,
        IsolationDomain::DeterministicSim,
        "SIM transcript must declare DeterministicSim isolation"
    );
    let IsolationDomain::SeparateOsBinaries {
        caller_pid,
        host_pid,
    } = zenoh.isolation
    else {
        panic!(
            "Zenoh transcript must declare SeparateOsBinaries isolation, found {:?}",
            zenoh.isolation
        );
    };
    assert_ne!(caller_pid, 0, "caller OS PID must be nonzero");
    assert_ne!(host_pid, 0, "host OS PID must be nonzero");
    assert_ne!(
        caller_pid, host_pid,
        "caller and host must run in separate OS processes"
    );
    assert_ne!(
        caller_pid, orchestrator_pid,
        "caller must not share the orchestrator OS process"
    );
    assert_ne!(
        host_pid, orchestrator_pid,
        "host must not share the orchestrator OS process"
    );
}

fn assert_matches_baseline(sim: &ParityTranscript) {
    let baseline = expected_for(sim.case);
    assert_eq!(
        sim.settlements, baseline.settlements,
        "transcript settlements did not match baseline for {:?}",
        sim.case
    );
    assert_eq!(
        sim.host_counter_after, baseline.host_counter_after,
        "host counter did not match baseline for {:?}",
        sim.case
    );
    assert_eq!(
        sim.sibling_counter_after, baseline.sibling_counter_after,
        "sibling counter did not match baseline for {:?}",
        sim.case
    );
    assert_eq!(
        sim.runtime_transition, baseline.runtime_transition,
        "runtime epoch transition did not match baseline for {:?}",
        sim.case
    );
}

/// Assert exact behavioral equivalence between the deterministic simulator
/// transcript and the separate-OS-binary mTLS Zenoh transcript, plus distinct
/// OS process isolation and non-vacuous per-case semantic expectations.
pub(super) fn assert_parity_equivalence(
    sim: &ParityTranscript,
    zenoh: &ParityTranscript,
    orchestrator_pid: u32,
) {
    assert_eq!(
        sim.case, zenoh.case,
        "parity transcripts must run the same case"
    );
    assert_eq!(
        sim.settlements, zenoh.settlements,
        "SIM and mTLS Zenoh settlements diverged for {:?}",
        sim.case
    );
    assert_eq!(
        sim.host_counter_after, zenoh.host_counter_after,
        "SIM and mTLS Zenoh host state diverged for {:?}",
        sim.case
    );
    assert_eq!(
        sim.sibling_counter_after, zenoh.sibling_counter_after,
        "SIM and mTLS Zenoh sibling state diverged for {:?}",
        sim.case
    );
    assert_eq!(
        sim.runtime_transition, zenoh.runtime_transition,
        "SIM and mTLS Zenoh runtime epoch transitions diverged for {:?}",
        sim.case
    );
    assert_isolation_domains(sim, zenoh, orchestrator_pid);
    assert_matches_baseline(sim);
}
