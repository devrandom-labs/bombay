//! `C-01..C-10` combined-failure and `FAIL-10` repeated partition, reunion,
//! and simultaneous host-restart campaign suite (`#486`, `DIST1`).

mod artifact;
#[cfg(feature = "durable")]
mod credit_jobs;
mod durable_evidence;
#[cfg(feature = "durable")]
mod durable_ledger;
#[cfg(feature = "durable")]
mod durable_runner;
#[cfg(feature = "durable")]
mod durable_sim;
mod fault;
#[cfg(feature = "durable")]
mod job_cycle;
mod law;
mod live_peer;
mod live_runner;
#[cfg(feature = "durable")]
mod quarantine_runner;
mod sim_runner;
mod sim_topology;
#[cfg(feature = "durable")]
mod wake_subjects;

use core::num::NonZeroU64;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use artifact::{
    CampaignEnv, CampaignReplay, REPLAY_VERSION, decode_replay, encode_replay, read_replay,
    write_replay,
};
use durable_evidence::DurableEvidence;
use fault::{FaultPlan, Peer, PlacedFault, plan_for};
use law::{CallId, CallerOutcome, CampaignTranscript, ExpectedSubstrate, LawViolation, judge};
use live_runner::CampaignLiveRunner;
use sim_runner::CampaignSimRunner;

/// Closed set of combined-failure scenarios (`C-01..C-10`).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum CampaignCase {
    CommitThenCrashDuringRelocation,         // C-01
    PartitionSplitBrainAttempt,              // C-02
    RevocationDuringSaturatedWait,           // C-03
    ShutdownDuringPendingRemoteAndDurable,   // C-04
    CrashBetweenCommitAndRelay,              // C-05
    IncompatiblePersistedStateAndMissedWake, // C-06
    DuplicateNodeKeyMount,                   // C-07 (Step 5, after #513)
    RollingVersionSkew,                      // C-08
    StaleBackupRestore,                      // C-09
    InvalidIdentityAndAbsentActorFlood,      // C-10
}

impl CampaignCase {
    const ALL: [Self; 10] = [
        Self::CommitThenCrashDuringRelocation,
        Self::PartitionSplitBrainAttempt,
        Self::RevocationDuringSaturatedWait,
        Self::ShutdownDuringPendingRemoteAndDurable,
        Self::CrashBetweenCommitAndRelay,
        Self::IncompatiblePersistedStateAndMissedWake,
        Self::DuplicateNodeKeyMount,
        Self::RollingVersionSkew,
        Self::StaleBackupRestore,
        Self::InvalidIdentityAndAbsentActorFlood,
    ];

    #[must_use]
    const fn slug(self) -> &'static str {
        match self {
            Self::CommitThenCrashDuringRelocation => "c01",
            Self::PartitionSplitBrainAttempt => "c02",
            Self::RevocationDuringSaturatedWait => "c03",
            Self::ShutdownDuringPendingRemoteAndDurable => "c04",
            Self::CrashBetweenCommitAndRelay => "c05",
            Self::IncompatiblePersistedStateAndMissedWake => "c06",
            Self::DuplicateNodeKeyMount => "c07",
            Self::RollingVersionSkew => "c08",
            Self::StaleBackupRestore => "c09",
            Self::InvalidIdentityAndAbsentActorFlood => "c10",
        }
    }

    #[must_use]
    const fn tag(self) -> u8 {
        match self {
            Self::CommitThenCrashDuringRelocation => 1,
            Self::PartitionSplitBrainAttempt => 2,
            Self::RevocationDuringSaturatedWait => 3,
            Self::ShutdownDuringPendingRemoteAndDurable => 4,
            Self::CrashBetweenCommitAndRelay => 5,
            Self::IncompatiblePersistedStateAndMissedWake => 6,
            Self::DuplicateNodeKeyMount => 7,
            Self::RollingVersionSkew => 8,
            Self::StaleBackupRestore => 9,
            Self::InvalidIdentityAndAbsentActorFlood => 10,
        }
    }
}

/// Deterministic seed selecting a campaign case and fault perturbation stream.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct CampaignSeed {
    value: u64,
    case: CampaignCase,
}

/// Execution substrate proof carried inside every [`CampaignTranscript`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Substrate {
    DeterministicSim,
    SeparateOsBinaries(OsIsolation),
}

/// One record per peer generation, so a restart shows a distinct PID, plus the identities
/// and ordered schedule that let [`judge`] re-derive every router cut from the plan alone.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct OsIsolation {
    orchestrator_pid: u32,
    generations: Vec<PeerGeneration>,
    identities: Vec<LiveIdentity>,
    schedule: Vec<LiveStep>,
    /// What a durable case observed beyond the schedule; `None` for every other case.
    durable: Option<Box<DurableEvidence>>,
}

/// Node AID and mesh `ZenohId`s one live peer generation reported at startup; router ACL
/// subjects and targets resolve to peers only through these.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct LiveIdentity {
    peer: Peer,
    generation: u8,
    node_aid: String,
    zids: Vec<String>,
}

/// Whether every actor of a gracefully stopped host retired completely and without a failure.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum HostRetirement {
    Clean,
    Unproven,
}

/// What one graceful host shutdown settled.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct HostShutdown {
    unread_count: usize,
    retirement: HostRetirement,
}

/// One caller call paired with the schema version it requested and the host advertised.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct SchemaProbe {
    call: CallId,
    requested: NonZeroU64,
    advertised: NonZeroU64,
}

/// One orchestrator step in execution order: a planned fault, a caller call, a caller
/// warm-up read, or live case evidence judged directly from the replayable transcript.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum LiveStep {
    Fault(PlacedFault),
    Call(CallId),
    WarmRoute(RouteWarmth),
    /// C-03: call issued while the caller grant was revoked and the mailbox was saturated.
    RevokedUnderSaturation(CallId),
    /// The saturated host counter was released, and this many held calls applied only then.
    GateReleased {
        held_applies: u64,
    },
    /// The gate was released, but the saturated host counter had applied no held call.
    GateStalled,
    /// C-04: graceful shutdown of a saturated host before a host-crashing restart.
    HostShutdown(HostShutdown),
    /// C-08: the host advertised its rolled schema version to every subscribed caller once.
    SchemaPush,
    /// C-08: schema versions of the call directly before it, issued with both links open.
    SchemaProbe(SchemaProbe),
    /// C-05: the host applied this job call, which an earlier `Call` committed.
    DurableApplied(CallId),
    /// C-05: the acknowledgement of this applied call crossed back to a caller generation, which
    /// stored its job as done.
    DurableAcknowledged(CallId),
    /// C-05: the caller read the settled value of this applied job call back.
    DurableConfirmed(CallId),
    /// C-05: the host advertised its queue to every subscribed caller again.
    DiscoveryRepublished,
}

/// Result of one caller warm-up read: the route answered, or the last read settled cold.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum RouteWarmth {
    Warm,
    Cold(CallerOutcome),
}

/// Generation and OS process identity of one peer instance.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PeerGeneration {
    peer: Peer,
    generation: u8,
    pid: u32,
}

/// Seed budget tier for live multi-process campaigns (`BOMBAY_CAMPAIGN_LIVE`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LiveSeeds {
    PullRequest,
    Nightly,
}

impl LiveSeeds {
    #[must_use]
    const fn seed_count(self) -> u32 {
        match self {
            Self::PullRequest => artifact::LIVE_SEEDS_PR,
            Self::Nightly => artifact::LIVE_SEEDS_NIGHTLY,
        }
    }
}

/// Output of one SIM run, pairing its [`CampaignTranscript`] with the check of the evidence that
/// only a re-execution reproduces. A live run cannot be re-executed, so its transcript carries
/// everything that [`judge`] needs.
struct CampaignRunOutcome {
    transcript: CampaignTranscript,
    scenario_check: Result<(), LawViolation>,
}

/// Backend capable of executing one seeded campaign plan to a [`CampaignTranscript`].
trait CampaignRunner {
    fn run(&self, seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript;
}

fn run_sim_campaign_case(case: CampaignCase) {
    let env = CampaignEnv::from_process().expect("valid BOMBAY_CAMPAIGN_* environment");
    let count = env.sim_seeds.get();
    let started = Instant::now();

    for offset in 0..count {
        let seed = CampaignSeed {
            value: env.base_seed.wrapping_add(u64::from(offset)),
            case,
        };
        let plan = plan_for(seed);
        let outcome = CampaignSimRunner::run_checked(seed, &plan);
        if offset == 0 {
            let second = CampaignSimRunner::run_checked(seed, &plan);
            assert_eq!(
                outcome.transcript, second.transcript,
                "SIM campaign must be deterministic across fresh topologies for {seed:?}"
            );
            assert_eq!(
                outcome.scenario_check, second.scenario_check,
                "SIM scenario checks must be deterministic across fresh topologies for {seed:?}"
            );
        }
        let verdict =
            judge(&plan, ExpectedSubstrate::Sim, &outcome.transcript).and(outcome.scenario_check);
        if let Err(violation) = verdict {
            fail_with_replay(
                &env,
                &CampaignReplay {
                    version: REPLAY_VERSION,
                    seed,
                    expected_substrate: ExpectedSubstrate::Sim,
                    plan,
                    violation,
                    transcript: outcome.transcript,
                },
            );
        }
    }

    let elapsed = started.elapsed();
    eprintln!(
        "campaign sim {} passed {} seeds in {:.3}s",
        case.slug(),
        count,
        elapsed.as_secs_f64()
    );
}

/// Print, then try to persist, a failing seed's self-contained replay and fail the test.
fn fail_with_replay(env: &CampaignEnv, replay: &CampaignReplay) -> ! {
    let json = serde_json::to_string_pretty(replay).expect("serialize campaign replay for stderr");
    // Always emit the self-contained replay to stderr before attempting disk IO
    // so read-only Nix sandboxes never lose the failing artifact.
    eprintln!("campaign replay json:\n{json}");
    match write_replay(&env.artifact_dir, replay) {
        Ok(path) => eprintln!("campaign replay written to {}", path.display()),
        Err(error) => eprintln!("campaign replay write skipped: {error}"),
    }
    panic!("campaign law violation: {}", replay.violation);
}

/// Break the durable evidence of a passing live run, and require that the stored artifact alone
/// reproduces the violation. A case without durable evidence has nothing to break.
fn assert_artifact_reproduces_broken_evidence(
    seed: CampaignSeed,
    expected_substrate: ExpectedSubstrate,
    plan: &FaultPlan,
    mut transcript: CampaignTranscript,
) {
    let Substrate::SeparateOsBinaries(OsIsolation {
        durable: Some(evidence),
        ..
    }) = &mut transcript.substrate
    else {
        return;
    };
    match evidence.as_mut() {
        DurableEvidence::Relay(backlog) => backlog.drains.clear(),
        DurableEvidence::Quarantine(quarantine) => quarantine.cycles.clear(),
    }
    let violation = judge(plan, expected_substrate, &transcript)
        .expect_err("broken durable evidence must fail the live campaign");
    let bytes = encode_replay(&CampaignReplay {
        version: REPLAY_VERSION,
        seed,
        expected_substrate,
        plan: plan.clone(),
        violation: violation.clone(),
        transcript,
    })
    .expect("encode the live artifact");
    let loaded = decode_replay(&bytes).expect("decode the live artifact");
    assert_eq!(
        judge(&loaded.plan, loaded.expected_substrate, &loaded.transcript),
        Err(violation),
        "a stored live artifact must reproduce its violation for {seed:?}"
    );
}

fn run_live_campaign_case(case: CampaignCase) {
    let env = CampaignEnv::from_process().expect("valid BOMBAY_CAMPAIGN_* environment");
    let count = env.live_seeds.seed_count();
    let expected = ExpectedSubstrate::Live {
        orchestrator_pid: std::process::id(),
    };
    for offset in 0..count {
        let started = Instant::now();
        let seed = CampaignSeed {
            value: env.base_seed.wrapping_add(u64::from(offset)),
            case,
        };
        let plan = plan_for(seed);
        let transcript = CampaignLiveRunner.run(seed, &plan);
        if let Err(violation) = judge(&plan, expected, &transcript) {
            fail_with_replay(
                &env,
                &CampaignReplay {
                    version: REPLAY_VERSION,
                    seed,
                    expected_substrate: expected,
                    plan,
                    violation,
                    transcript,
                },
            );
        }
        assert_artifact_reproduces_broken_evidence(seed, expected, &plan, transcript);
        eprintln!(
            "campaign live {} seed {:#x} passed in {:.3}s",
            case.slug(),
            seed.value,
            started.elapsed().as_secs_f64()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "spawned by CampaignLiveRunner as an isolated OS peer or router process"]
async fn campaign_live_peer() {
    live_peer::run_from_env().await;
}

#[test]
fn live_revocation_during_saturated_wait() {
    run_live_campaign_case(CampaignCase::RevocationDuringSaturatedWait);
}

#[test]
fn live_shutdown_during_pending_remote_and_durable() {
    run_live_campaign_case(CampaignCase::ShutdownDuringPendingRemoteAndDurable);
}

#[cfg(feature = "durable")]
#[test]
fn live_crash_between_commit_and_relay() {
    run_live_campaign_case(CampaignCase::CrashBetweenCommitAndRelay);
}

#[cfg(feature = "durable")]
#[test]
fn live_incompatible_persisted_state_and_missed_wake() {
    run_live_campaign_case(CampaignCase::IncompatiblePersistedStateAndMissedWake);
}

#[test]
fn live_rolling_version_skew() {
    run_live_campaign_case(CampaignCase::RollingVersionSkew);
}

#[test]
fn live_invalid_identity_and_absent_actor_flood() {
    run_live_campaign_case(CampaignCase::InvalidIdentityAndAbsentActorFlood);
}

#[test]
fn sim_revocation_during_saturated_wait() {
    run_sim_campaign_case(CampaignCase::RevocationDuringSaturatedWait);
}

#[test]
fn sim_shutdown_during_pending_remote_and_durable() {
    run_sim_campaign_case(CampaignCase::ShutdownDuringPendingRemoteAndDurable);
}

#[cfg(feature = "durable")]
#[test]
fn sim_crash_between_commit_and_relay() {
    run_sim_campaign_case(CampaignCase::CrashBetweenCommitAndRelay);
}

#[cfg(feature = "durable")]
#[test]
fn sim_incompatible_persisted_state_and_missed_wake() {
    run_sim_campaign_case(CampaignCase::IncompatiblePersistedStateAndMissedWake);
}

#[test]
fn sim_rolling_version_skew() {
    run_sim_campaign_case(CampaignCase::RollingVersionSkew);
}

#[test]
fn sim_invalid_identity_and_absent_actor_flood() {
    run_sim_campaign_case(CampaignCase::InvalidIdentityAndAbsentActorFlood);
}

#[test]
fn sim_replays_an_explicit_artifact() {
    let env = CampaignEnv::from_process().expect("valid BOMBAY_CAMPAIGN_* environment");
    if let Some(path) = env.replay_path {
        let loaded = read_replay(&path).expect("read BOMBAY_CAMPAIGN_REPLAY artifact");
        let stored_verdict = judge(&loaded.plan, loaded.expected_substrate, &loaded.transcript);
        if loaded.transcript.substrate == Substrate::DeterministicSim
            && sim_runner::supports_case(loaded.seed.case)
        {
            let first = CampaignSimRunner::run_checked(loaded.seed, &loaded.plan);
            let second = CampaignSimRunner::run_checked(loaded.seed, &loaded.plan);
            assert_eq!(
                first.transcript, second.transcript,
                "explicit SIM replay must remain deterministic for {:?}",
                loaded.seed
            );
            assert_eq!(
                first.scenario_check, second.scenario_check,
                "explicit SIM scenario check must remain deterministic for {:?}",
                loaded.seed
            );
            let reproduced = match stored_verdict {
                Err(violation) => violation,
                Ok(()) => judge(&loaded.plan, loaded.expected_substrate, &first.transcript)
                    .and(first.scenario_check)
                    .expect_err("re-executed SIM replay must reproduce scenario LawViolation"),
            };
            assert_eq!(reproduced, loaded.violation);
        } else {
            let rerun =
                stored_verdict.expect_err("stored replay transcript must reproduce a LawViolation");
            assert_eq!(rerun, loaded.violation);
        }
        return;
    }

    let seed = CampaignSeed {
        value: artifact::DEFAULT_CAMPAIGN_SEED,
        case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
    };
    let plan = plan_for(seed);
    let mut transcript = CampaignSimRunner.run(seed, &plan);
    let forged_call = transcript
        .attempts
        .iter()
        .find(|attempt| attempt.origin == law::AttemptOrigin::ForgedIdentity)
        .expect("C-10 transcript must include a forged attempt")
        .call;
    transcript.timeline.push(law::TimelineEvent {
        barrier: law::Barrier(999),
        kind: law::TimelineEventKind::EffectApplied(law::AppliedEffect {
            call: forged_call,
            writer: Peer::Host,
            session: 1,
            epoch: 0,
            value: 999,
        }),
    });
    let expected_violation = judge(&plan, ExpectedSubstrate::Sim, &transcript)
        .expect_err("mutated C-10 transcript must violate ForgedNeverApplied");
    assert_eq!(expected_violation.law, law::CampaignLaw::ForgedNeverApplied);

    let replay = CampaignReplay {
        version: REPLAY_VERSION,
        seed,
        expected_substrate: ExpectedSubstrate::Sim,
        plan,
        violation: expected_violation.clone(),
        transcript,
    };
    let encoded = encode_replay(&replay).expect("encode synthetic replay");
    let loaded = decode_replay(&encoded).expect("decode synthetic replay");
    assert_eq!(loaded, replay);
    let reproduced = judge(&loaded.plan, loaded.expected_substrate, &loaded.transcript)
        .expect_err("replayed artifact must reproduce stored violation");
    assert_eq!(reproduced, expected_violation);
}
