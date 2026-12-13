use std::collections::BTreeSet;
use std::env;
#[cfg(unix)]
use std::ffi::OsStr;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::mem;
use std::num::{IntErrorKind, NonZeroU32, ParseIntError};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use proptest::strategy::ValueTree;
use serde::{Deserialize, Serialize};

use super::actor::AttemptId;
use super::campaign::{
    Ending, GENERATOR, Group, Replay, ReplayError, Schedule, Seed, SeededRun, VERSION, expand,
    generate, replay_json, run_seeded, run_twice, sequence,
};
use super::oracle::{Assessment, Cut, Failure, Law, Milestone, Mismatch, Subject, check};
use super::runner::Fixture;
use super::script::{Action, NetworkAction, PacketLabel, Scenario};
#[cfg(feature = "conformance")]
use super::trace::{BindingRow, Role};
use super::trace::{
    Boot, CallerOutcome, ControlRow, DropCause, Inapplicable, Mailbox, Observation, OutcomeRow,
    PacketEvent, PacketRow, Refusal, Stage, Trace, TraceRow, Verification,
};

const SEED: Seed = Seed {
    value: 0x0b0b_ba11_5eed_0473,
    cases: NonZeroU32::new(32).expect("routine case count"),
};
const SCHEDULED_SEEDS: [u64; 4] = [
    0x0b0b_ba11_5eed_0474,
    0x0b0b_ba11_5eed_0475,
    0x0b0b_ba11_5eed_0476,
    0x0b0b_ba11_5eed_0477,
];
const RETAINED: &[u8] = include_bytes!("replay-retention.json");

fn assess(fixture: Fixture, scenario: &Scenario) -> Assessment {
    let trace = run_twice(fixture, scenario).expect("deterministic fresh topologies");
    check(scenario, &trace)
}

fn passed(scenario: &Scenario) -> BTreeSet<Cut> {
    match assess(Fixture::Healthy, scenario) {
        Assessment::Passed { exercised } => exercised,
        other => panic!("healthy witness must pass, got {other:?}"),
    }
}

fn one(group: Group) -> Scenario {
    expand(&[Some(group)], Ending::Open)
}

#[test]
fn each_cut_has_a_fixed_witness_with_its_exact_cut_set() {
    let witnesses = [
        (one(Group::Request), vec![]),
        (one(Group::Lost), vec![Cut::Loss]),
        (one(Group::Delayed(1)), vec![Cut::Delay]),
        (one(Group::Reordered), vec![Cut::Reorder]),
        (one(Group::Duplicated), vec![Cut::Duplicate]),
        (one(Group::Partitioned), vec![Cut::Partition]),
        (one(Group::ReceiptLost), vec![Cut::ReceiptLoss]),
        (one(Group::CrashBeforeAdmission), vec![Cut::BeforeAdmission]),
        (
            one(Group::CrashAfterEffect),
            vec![Cut::EffectBeforeReply, Cut::Restart],
        ),
        (one(Group::CrashAfterReply), vec![Cut::AfterReply]),
        (one(Group::StaleRoute), vec![Cut::Route]),
        (one(Group::Rotated), vec![Cut::Key]),
        (one(Group::Tick(5)), vec![Cut::Timer]),
        (expand(&[], Ending::Revoked), vec![Cut::Grant]),
        (expand(&[], Ending::Expired), vec![Cut::AuthorityExpiry]),
    ];
    let mut union = BTreeSet::new();
    for (scenario, expected) in witnesses {
        let expected: BTreeSet<Cut> = expected.into_iter().collect();
        assert_eq!(passed(&scenario), expected, "{scenario:?}");
        union.extend(expected);
    }
    assert_eq!(union, BTreeSet::from(Cut::ALL));
}

#[derive(Clone, Copy, Debug)]
enum Hop {
    Deliver,
    Drop,
    Delay,
    Copy,
}

impl Hop {
    const ALL: [Self; 4] = [Self::Deliver, Self::Drop, Self::Delay, Self::Copy];

    fn cut(self) -> Option<Cut> {
        match self {
            Self::Deliver => None,
            Self::Drop => Some(Cut::Loss),
            Self::Delay => Some(Cut::Delay),
            Self::Copy => Some(Cut::Duplicate),
        }
    }

    /// Apply this hop and return how many copies reached the destination.
    fn carry(self, schedule: &mut Schedule, packet: PacketLabel) -> Option<u8> {
        match self {
            Self::Deliver => schedule.deliver(packet),
            Self::Drop => {
                schedule.network(packet, NetworkAction::Drop);
                return None;
            }
            Self::Delay => {
                schedule.delay(packet, 1);
                schedule.deliver(packet);
            }
            Self::Copy => {
                let copy = schedule.copy(packet);
                schedule.deliver(packet);
                schedule.deliver(copy);
                return Some(2);
            }
        }
        Some(1)
    }
}

fn exhaustive(request: Hop, reply: Hop) -> (Scenario, BTreeSet<Cut>) {
    let mut cuts: BTreeSet<Cut> = request.cut().into_iter().collect();
    let mut schedule = Schedule::new();
    schedule.try_group(1, |schedule| {
        let attempt = schedule.attempt(0);
        let sent = schedule.submit(attempt, sequence(attempt));
        let Some(copies) = request.carry(schedule, sent) else {
            schedule.push(Action::Expire(attempt));
            return;
        };
        for _ in 0..copies {
            schedule.push(Action::Admit(attempt));
        }
        cuts.extend(reply.cut());
        let response = schedule.publish(attempt);
        match reply.carry(schedule, response) {
            Some(_) => schedule.push(Action::AcceptReply(attempt)),
            None => schedule.push(Action::Expire(attempt)),
        };
    });
    (schedule.scenario(), cuts)
}

#[test]
fn every_small_request_and_reply_hop_combination_has_its_exact_cut_set() {
    let mut cases = 0;
    for request in Hop::ALL {
        for reply in Hop::ALL {
            if matches!(request, Hop::Drop) && !matches!(reply, Hop::Deliver) {
                continue;
            }
            let (scenario, expected) = exhaustive(request, reply);
            assert_eq!(passed(&scenario), expected, "{request:?} then {reply:?}");
            cases += 1;
        }
    }
    assert_eq!(cases, 13);
}

#[test]
fn a_second_actual_actor_effect_violates_no_double_effect() {
    let scenario = one(Group::Request);
    assert_eq!(passed(&scenario), BTreeSet::new());
    let Assessment::Violated(violation) = assess(Fixture::DoubleEffect, &scenario) else {
        panic!("the injected second effect must violate a law");
    };
    let failure = violation.failure;
    assert_eq!(failure.law, Law::NoDoubleEffect);
    assert_eq!(failure.cut, Cut::Duplicate);
    assert_eq!(failure.subject, Subject::Attempt(AttemptId(4)));
    assert_eq!(failure.mismatch, Mismatch::Repeated(Milestone::Effect));
    assert!(
        !failure.action.authored(),
        "the horizon drain observes the extra effect"
    );
    assert!(
        violation
            .rows
            .iter()
            .any(|row| matches!(&row.observation, Observation::Effect(effect) if effect.attempt == AttemptId(4))),
        "{violation:?}"
    );
}

#[test]
fn an_omitted_drop_row_violates_packet_accounting_at_the_authored_drop() {
    let scenario = one(Group::Lost);
    assert_eq!(passed(&scenario), BTreeSet::from([Cut::Loss]));
    let Assessment::Violated(violation) = assess(Fixture::OmitDropRow, &scenario) else {
        panic!("the omitted drop row must violate a law");
    };
    let drop = scenario
        .actions
        .iter()
        .find(|action| {
            matches!(
                action.action,
                Action::Network {
                    operation: NetworkAction::Drop,
                    ..
                }
            )
        })
        .expect("authored drop");
    let Action::Network { packet, .. } = drop.action else {
        panic!("authored drop names a packet");
    };
    assert_eq!(violation.failure.law, Law::PacketAccounting);
    assert_eq!(violation.failure.cut, Cut::Loss);
    assert_eq!(violation.failure.action, drop.id);
    assert_eq!(violation.failure.subject, Subject::Packet(packet));
    assert_eq!(
        violation.failure.mismatch,
        Mismatch::Missing(Milestone::Terminal)
    );
    assert_eq!(violation.rows, []);
}

#[test]
fn generated_cases_are_legal_deterministic_and_cover_every_cut() {
    for tree in generate(SEED).expect("seeded generation") {
        let scenario = tree.current();
        scenario.validate().expect("generated schedules are valid");
        let trace = run_twice(Fixture::Healthy, &scenario).expect("deterministic case");
        let inapplicable = trace.rows.iter().find(|row| {
            row.action.authored()
                && matches!(
                    row.observation,
                    Observation::Control(ControlRow::Inapplicable(_))
                )
        });
        assert_eq!(inapplicable, None, "{scenario:?}");
    }
    match run_seeded(Fixture::Healthy, SEED).expect("seeded campaign") {
        SeededRun::Passed { exercised } => assert_eq!(exercised, BTreeSet::from(Cut::ALL)),
        other => panic!("healthy seeded campaign failed: {other:?}"),
    }
}

#[test]
fn retained_replay_window_shrinks_to_a_minimal_replayable_restart() {
    let SeededRun::Failed(replay) =
        run_seeded(Fixture::RetainReplay, SEED).expect("seeded inversion")
    else {
        panic!("replay-window retention must fail the seeded campaign");
    };
    assert_eq!(replay.failure.law, Law::ReplayLifetime);
    assert_eq!(replay.failure.cut, Cut::Restart);
    assert_eq!(
        replay.failure.mismatch,
        Mismatch::Missing(Milestone::Reservation)
    );
    let groups = replay.scenario.groups();
    let [0, failing] = groups.as_slice() else {
        panic!("only the boot prologue and the failing restart remain: {groups:?}");
    };
    let restart = replay.scenario.without_group(0).actions;
    let crashes = restart
        .iter()
        .filter(|action| matches!(action.action, Action::Crash(_)))
        .count();
    assert_eq!(crashes, 1, "group {failing} keeps exactly one crash");
    for group in groups.iter().copied() {
        let smaller = replay.scenario.without_group(group);
        let still = smaller.validate().is_ok()
            && matches!(assess(replay.fixture, &smaller), Assessment::Violated(violation) if violation.failure == replay.failure);
        assert!(!still, "deleting group {group} still reproduces");
    }
    let json = serde_json::to_vec_pretty(&replay).expect("replay serializes");
    assert_eq!(replay_json(&json).expect("fresh replay"), *replay);
    let retained = replay_json(RETAINED);
    assert!(
        matches!(&retained, Ok(retained) if *retained == *replay),
        "retained artifact {retained:?} differs from:\n{}",
        String::from_utf8_lossy(&json)
    );
}

#[test]
fn a_replay_with_a_different_trace_is_refused() {
    let mut replay = replay_json(RETAINED).expect("retained artifact reproduces");
    replay.trace.pending.push(PacketLabel {
        send: replay.failure.action,
        copy: 9,
    });
    let json = serde_json::to_vec(&replay).expect("replay serializes");
    assert!(matches!(
        replay_json(&json),
        Err(ReplayError::NotReproduced)
    ));
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
enum CampaignConfigError {
    #[error("BOMBAY_SIM_SEED must be valid UTF-8, got {0:?}")]
    NonUtf8Seed(OsString),
    #[error("BOMBAY_SIM_SEED must be a u64, got {value:?}: {source}")]
    InvalidSeed {
        value: String,
        #[source]
        source: ParseIntError,
    },
    #[error("BOMBAY_SIM_CASES must be valid UTF-8, got {0:?}")]
    NonUtf8Cases(OsString),
    #[error("BOMBAY_SIM_CASES must be a non-zero u32, got {value:?}: {source}")]
    InvalidCases {
        value: String,
        #[source]
        source: ParseIntError,
    },
    #[error("BOMBAY_SIM_ARTIFACT_DIR must not be empty")]
    EmptyArtifactDir,
}

#[derive(Debug, thiserror::Error)]
enum ArtifactWriteError {
    #[error("failed to serialize JSON artifact: {0}")]
    Json(#[from] serde_json::Error),
    #[error("failed to write JSON artifact at {}: {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum CampaignTopology {
    TwoHostClusterSimulator,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum CampaignStatus {
    Passed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct CampaignManifest {
    version: u16,
    generator: u16,
    topology: CampaignTopology,
    seed: u64,
    cases: NonZeroU32,
    exercised_cuts: BTreeSet<Cut>,
    status: CampaignStatus,
}

#[derive(Debug)]
struct CampaignEnv {
    seed: Option<OsString>,
    cases: Option<OsString>,
    artifact_dir: Option<OsString>,
}

impl CampaignEnv {
    fn capture() -> Self {
        Self {
            seed: env::var_os("BOMBAY_SIM_SEED"),
            cases: env::var_os("BOMBAY_SIM_CASES"),
            artifact_dir: env::var_os("BOMBAY_SIM_ARTIFACT_DIR"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CampaignSettings {
    seed: Seed,
    artifact_dir: Option<PathBuf>,
}

impl TryFrom<CampaignEnv> for CampaignSettings {
    type Error = CampaignConfigError;

    fn try_from(raw: CampaignEnv) -> Result<Self, Self::Error> {
        let value = match raw.seed {
            None => SEED.value,
            Some(os) => {
                let text = os.into_string().map_err(Self::Error::NonUtf8Seed)?;
                text.parse::<u64>()
                    .map_err(|source| Self::Error::InvalidSeed {
                        value: text,
                        source,
                    })?
            }
        };
        let cases = match raw.cases {
            None => SEED.cases,
            Some(os) => {
                let text = os.into_string().map_err(Self::Error::NonUtf8Cases)?;
                text.parse::<NonZeroU32>()
                    .map_err(|source| Self::Error::InvalidCases {
                        value: text,
                        source,
                    })?
            }
        };
        let artifact_dir = match raw.artifact_dir {
            None => None,
            Some(os) if os.is_empty() => return Err(Self::Error::EmptyArtifactDir),
            Some(os) => Some(PathBuf::from(os)),
        };
        Ok(Self {
            seed: Seed { value, cases },
            artifact_dir,
        })
    }
}

#[derive(Debug)]
enum ReplayFlush {
    Disabled,
    Written(PathBuf),
    Failed(ArtifactWriteError),
}

#[derive(Debug)]
enum CampaignFailure {
    MissingCuts {
        seed: Seed,
        missing: BTreeSet<Cut>,
    },
    ManifestWrite {
        manifest: Box<CampaignManifest>,
        error: ArtifactWriteError,
    },
    Minimized {
        replay: Box<Replay>,
        flush: ReplayFlush,
    },
    Exhausted {
        replay: Box<Replay>,
        flush: ReplayFlush,
    },
    Incomplete {
        scenario: Scenario,
        trace: Trace,
        missing: BTreeSet<Cut>,
    },
    Infrastructure(ReplayError),
}

impl fmt::Display for CampaignFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingCuts { seed, missing } => write!(
                f,
                "seed {} with {} cases leaves cuts unexercised: {missing:?}",
                seed.value,
                seed.cases.get()
            ),
            Self::ManifestWrite { manifest, error } => write!(
                f,
                "campaign passed for seed {} ({} cases) but writing manifest failed: {error}",
                manifest.seed,
                manifest.cases.get()
            ),
            Self::Minimized { replay, flush } => {
                let json = serde_json::to_string_pretty(replay).expect("replay serializes");
                match flush {
                    ReplayFlush::Disabled => write!(
                        f,
                        "campaign failure, minimized to the deletion fixed point; replay with BOMBAY_SIM_REPLAY:\n{json}"
                    ),
                    ReplayFlush::Written(path) => write!(
                        f,
                        "campaign failure, minimized to the deletion fixed point; flushed replay artifact to {}; replay with BOMBAY_SIM_REPLAY={}:\n{json}",
                        path.display(),
                        path.display()
                    ),
                    ReplayFlush::Failed(error) => write!(
                        f,
                        "campaign failure, minimized to the deletion fixed point (also failed to flush replay artifact: {error}); replay with BOMBAY_SIM_REPLAY:\n{json}"
                    ),
                }
            }
            Self::Exhausted { replay, flush } => {
                let json = serde_json::to_string_pretty(replay).expect("replay serializes");
                match flush {
                    ReplayFlush::Disabled => write!(
                        f,
                        "campaign failure; the shrink budget ran out, so this is the smallest reproduced candidate, not a minimal one:\n{json}"
                    ),
                    ReplayFlush::Written(path) => write!(
                        f,
                        "campaign failure; the shrink budget ran out (flushed replay artifact to {}); smallest reproduced candidate:\n{json}",
                        path.display()
                    ),
                    ReplayFlush::Failed(error) => write!(
                        f,
                        "campaign failure; the shrink budget ran out (also failed to flush replay artifact: {error}); smallest reproduced candidate:\n{json}"
                    ),
                }
            }
            Self::Incomplete {
                scenario,
                trace,
                missing,
            } => write!(
                f,
                "incomplete case missing {missing:?}:\n{}\n{}",
                serde_json::to_string_pretty(scenario).expect("scenario serializes"),
                serde_json::to_string_pretty(trace).expect("trace serializes")
            ),
            Self::Infrastructure(error) => write!(f, "campaign infrastructure failed: {error}"),
        }
    }
}

fn manifest_filename(seed: u64) -> String {
    format!("campaign-{seed}.json")
}

fn replay_filename(seed: u64) -> String {
    format!("replay-{seed}.json")
}

fn write_json_artifact<Payload: Serialize>(
    dir: &Path,
    filename: &str,
    payload: &Payload,
) -> Result<PathBuf, ArtifactWriteError> {
    fs::create_dir_all(dir).map_err(|source| ArtifactWriteError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    let path = dir.join(filename);
    let bytes = serde_json::to_vec_pretty(payload)?;
    let mut file = fs::File::create(&path).map_err(|source| ArtifactWriteError::Io {
        path: path.clone(),
        source,
    })?;
    file.write_all(&bytes)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.flush())
        .map_err(|source| ArtifactWriteError::Io {
            path: path.clone(),
            source,
        })?;
    Ok(path)
}

fn flush_replay(artifact_dir: Option<&Path>, seed: u64, replay: &Replay) -> ReplayFlush {
    let Some(dir) = artifact_dir else {
        return ReplayFlush::Disabled;
    };
    match write_json_artifact(dir, &replay_filename(seed), replay) {
        Ok(path) => ReplayFlush::Written(path),
        Err(error) => ReplayFlush::Failed(error),
    }
}

fn execute_campaign(
    fixture: Fixture,
    settings: &CampaignSettings,
) -> Result<CampaignManifest, CampaignFailure> {
    let seed = settings.seed;
    match run_seeded(fixture, seed) {
        Ok(SeededRun::Passed { exercised }) => {
            let missing: BTreeSet<Cut> = BTreeSet::from(Cut::ALL)
                .difference(&exercised)
                .copied()
                .collect();
            if !missing.is_empty() {
                return Err(CampaignFailure::MissingCuts { seed, missing });
            }
            let manifest = CampaignManifest {
                version: VERSION,
                generator: GENERATOR,
                topology: CampaignTopology::TwoHostClusterSimulator,
                seed: seed.value,
                cases: seed.cases,
                exercised_cuts: exercised,
                status: CampaignStatus::Passed,
            };
            if let Some(dir) = settings.artifact_dir.as_deref()
                && let Err(error) =
                    write_json_artifact(dir, &manifest_filename(seed.value), &manifest)
            {
                return Err(CampaignFailure::ManifestWrite {
                    manifest: Box::new(manifest),
                    error,
                });
            }
            Ok(manifest)
        }
        Ok(SeededRun::Failed(replay)) => {
            let flush = flush_replay(settings.artifact_dir.as_deref(), seed.value, &replay);
            Err(CampaignFailure::Minimized { replay, flush })
        }
        Err(ReplayError::Exhausted(replay)) => {
            let flush = flush_replay(settings.artifact_dir.as_deref(), seed.value, &replay);
            Err(CampaignFailure::Exhausted { replay, flush })
        }
        Ok(SeededRun::Incomplete {
            scenario,
            trace,
            missing,
        }) => Err(CampaignFailure::Incomplete {
            scenario,
            trace,
            missing,
        }),
        Err(error) => Err(CampaignFailure::Infrastructure(error)),
    }
}

/// Explicit modes: `BOMBAY_SIM_REPLAY=<json>`, or seeded campaigns configured with
/// `BOMBAY_SIM_SEED=<u64>`, `BOMBAY_SIM_CASES=<u32>` (default `32`, rejecting `0`),
/// and `BOMBAY_SIM_ARTIFACT_DIR=<path>`.
#[test]
fn campaign_replays_an_explicit_json_artifact_or_seed() {
    if let Some(path) = env::var_os("BOMBAY_SIM_REPLAY") {
        assert!(
            !path.is_empty(),
            "BOMBAY_SIM_REPLAY must be a readable JSON artifact path"
        );
        let bytes = fs::read(&path).expect("readable replay artifact");
        let replay = replay_json(&bytes).expect("replay reproduces its failure and trace");
        assert_eq!(replay.version, VERSION);
        return;
    }
    let settings = CampaignSettings::try_from(CampaignEnv::capture())
        .unwrap_or_else(|error| panic!("invalid simulation campaign configuration: {error}"));
    if let Err(failure) = execute_campaign(Fixture::Healthy, &settings) {
        panic!("{failure}");
    }
}

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(label: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            env::temp_dir().join(format!("bombay-cluster-sim-{label}-{}-{id}", process::id()));
        fs::create_dir_all(&path).expect("create scratch artifact directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.path));
    }
}

#[test]
fn campaign_env_parses_defaults_overrides_and_rejects_invalid_values() {
    let default = CampaignSettings::try_from(CampaignEnv {
        seed: None,
        cases: None,
        artifact_dir: None,
    })
    .expect("default campaign settings");
    assert_eq!(
        default,
        CampaignSettings {
            seed: SEED,
            artifact_dir: None,
        }
    );

    let custom = CampaignSettings::try_from(CampaignEnv {
        seed: Some(OsString::from("20261213")),
        cases: Some(OsString::from("256")),
        artifact_dir: Some(OsString::from("/tmp/sim-artifacts")),
    })
    .expect("explicit campaign settings");
    assert_eq!(
        custom,
        CampaignSettings {
            seed: Seed {
                value: 20_261_213,
                cases: NonZeroU32::new(256).expect("non-zero custom cases"),
            },
            artifact_dir: Some(PathBuf::from("/tmp/sim-artifacts")),
        }
    );

    let zero_cases = CampaignSettings::try_from(CampaignEnv {
        seed: None,
        cases: Some(OsString::from("0")),
        artifact_dir: None,
    })
    .expect_err("zero cases must be rejected");
    assert!(
        matches!(
            &zero_cases,
            CampaignConfigError::InvalidCases { value, source }
                if value == "0" && *source.kind() == IntErrorKind::Zero
        ),
        "unexpected zero-cases error: {zero_cases:?}"
    );

    for invalid_cases in ["", "-1", "abc", "4294967296", " 32"] {
        let err = CampaignSettings::try_from(CampaignEnv {
            seed: None,
            cases: Some(OsString::from(invalid_cases)),
            artifact_dir: None,
        })
        .expect_err("malformed BOMBAY_SIM_CASES must be rejected");
        assert!(
            matches!(err, CampaignConfigError::InvalidCases { .. }),
            "{invalid_cases:?} produced {err:?}"
        );
    }

    for invalid_seed in ["", "-1", "not-a-seed", "18446744073709551616"] {
        let err = CampaignSettings::try_from(CampaignEnv {
            seed: Some(OsString::from(invalid_seed)),
            cases: None,
            artifact_dir: None,
        })
        .expect_err("malformed BOMBAY_SIM_SEED must be rejected");
        assert!(
            matches!(err, CampaignConfigError::InvalidSeed { .. }),
            "{invalid_seed:?} produced {err:?}"
        );
    }

    let empty_dir = CampaignSettings::try_from(CampaignEnv {
        seed: None,
        cases: None,
        artifact_dir: Some(OsString::new()),
    })
    .expect_err("empty BOMBAY_SIM_ARTIFACT_DIR must be rejected");
    assert_eq!(empty_dir, CampaignConfigError::EmptyArtifactDir);

    #[cfg(unix)]
    {
        let raw = OsStr::from_bytes(&[0xff]).to_os_string();
        assert_eq!(
            CampaignSettings::try_from(CampaignEnv {
                seed: Some(raw.clone()),
                cases: None,
                artifact_dir: None,
            }),
            Err(CampaignConfigError::NonUtf8Seed(raw.clone()))
        );
        assert_eq!(
            CampaignSettings::try_from(CampaignEnv {
                seed: None,
                cases: Some(raw.clone()),
                artifact_dir: None,
            }),
            Err(CampaignConfigError::NonUtf8Cases(raw))
        );
    }
}

#[test]
fn campaign_writes_versioned_pass_manifest() {
    let pass_root = ScratchDir::new("pass");
    let pass_dir = pass_root.path().join("nested/artifacts");
    let pass_settings = CampaignSettings {
        seed: SEED,
        artifact_dir: Some(pass_dir.clone()),
    };
    let manifest = execute_campaign(Fixture::Healthy, &pass_settings)
        .expect("healthy routine seed passes and writes manifest");

    let manifest_path = pass_dir.join(manifest_filename(SEED.value));
    let absent_replay = pass_dir.join(replay_filename(SEED.value));
    assert!(manifest_path.is_file(), "pass manifest must be written");
    assert!(!absent_replay.exists(), "pass must not write a replay file");

    let raw_bytes = fs::read(&manifest_path).expect("readable pass manifest");
    let raw_json: serde_json::Value =
        serde_json::from_slice(&raw_bytes).expect("pass manifest is valid JSON");
    let object = raw_json
        .as_object()
        .expect("pass manifest is a JSON object");
    for key in [
        "version",
        "generator",
        "topology",
        "seed",
        "cases",
        "exercised_cuts",
        "status",
    ] {
        assert!(object.contains_key(key), "manifest missing key {key}");
    }
    let decoded: CampaignManifest =
        serde_json::from_slice(&raw_bytes).expect("manifest deserializes");
    assert_eq!(decoded, manifest);
    assert_eq!(decoded.version, VERSION);
    assert_eq!(decoded.generator, GENERATOR);
    assert_eq!(decoded.topology, CampaignTopology::TwoHostClusterSimulator);
    assert_eq!(decoded.seed, SEED.value);
    assert_eq!(decoded.cases, SEED.cases);
    assert_eq!(decoded.exercised_cuts, BTreeSet::from(Cut::ALL));
    assert_eq!(decoded.status, CampaignStatus::Passed);
}

#[test]
fn campaign_flushes_minimized_replay_artifact_on_failure() {
    let fail_root = ScratchDir::new("fail");
    let fail_settings = CampaignSettings {
        seed: SEED,
        artifact_dir: Some(fail_root.path().to_path_buf()),
    };
    let fail_outcome = execute_campaign(Fixture::RetainReplay, &fail_settings)
        .expect_err("RetainReplay defect must fail campaign");
    let CampaignFailure::Minimized { replay, flush } = fail_outcome else {
        panic!("expected minimized replay failure, got {fail_outcome:?}");
    };
    let ReplayFlush::Written(replay_path) = flush else {
        panic!("expected replay artifact flush, got {flush:?}");
    };
    assert_eq!(
        replay_path,
        fail_root.path().join(replay_filename(SEED.value))
    );
    assert!(
        !fail_root
            .path()
            .join(manifest_filename(SEED.value))
            .exists(),
        "failure must not write a pass manifest"
    );
    let flushed_bytes = fs::read(&replay_path).expect("readable flushed replay artifact");
    let replayed = replay_json(&flushed_bytes).expect("flushed replay artifact reproduces");
    assert_eq!(replayed, *replay);
    assert_eq!(replayed.failure.law, Law::ReplayLifetime);
    assert_eq!(replayed.failure.cut, Cut::Restart);
}

#[test]
fn campaign_handles_missing_cuts_and_unwritable_artifact_dir() {
    let missing_root = ScratchDir::new("missing-cuts");
    let single_case = CampaignSettings {
        seed: Seed {
            value: SEED.value,
            cases: NonZeroU32::new(1).expect("single case"),
        },
        artifact_dir: Some(missing_root.path().to_path_buf()),
    };
    let missing_outcome = execute_campaign(Fixture::Healthy, &single_case)
        .expect_err("single case cannot cover all 15 cuts");
    assert!(
        matches!(
            &missing_outcome,
            CampaignFailure::MissingCuts { missing, .. } if !missing.is_empty()
        ),
        "expected MissingCuts, got {missing_outcome:?}"
    );
    assert!(
        !missing_root
            .path()
            .join(manifest_filename(SEED.value))
            .exists(),
        "missing cuts must not write a pass manifest"
    );
    assert!(
        !missing_root
            .path()
            .join(replay_filename(SEED.value))
            .exists(),
        "missing cuts must not write a replay artifact"
    );

    let blocked_root = ScratchDir::new("unwritable");
    let regular_file = blocked_root.path().join("not-a-directory");
    fs::write(&regular_file, b"occupied").expect("create regular file");
    let blocked_settings = CampaignSettings {
        seed: SEED,
        artifact_dir: Some(regular_file),
    };
    let manifest_err = execute_campaign(Fixture::Healthy, &blocked_settings)
        .expect_err("manifest write failure must fail campaign");
    assert!(
        matches!(manifest_err, CampaignFailure::ManifestWrite { .. }),
        "expected ManifestWrite, got {manifest_err:?}"
    );
    let replay_err = execute_campaign(Fixture::RetainReplay, &blocked_settings)
        .expect_err("failure with unwritable dir must conserve both replay and I/O error");
    assert!(
        matches!(
            replay_err,
            CampaignFailure::Minimized {
                flush: ReplayFlush::Failed(_),
                ..
            }
        ),
        "expected Minimized with Failed flush, got {replay_err:?}"
    );
}

#[test]
fn pr_seed_and_scheduled_seeds_cover_all_fifteen_cuts() {
    let all_cuts = BTreeSet::from(Cut::ALL);
    let pr_manifest = execute_campaign(
        Fixture::Healthy,
        &CampaignSettings {
            seed: SEED,
            artifact_dir: None,
        },
    )
    .expect("deterministic PR seed must cover all 15 cuts");
    assert_eq!(pr_manifest.exercised_cuts, all_cuts);

    for value in SCHEDULED_SEEDS {
        let scheduled = Seed {
            value,
            cases: SEED.cases,
        };
        let manifest = execute_campaign(
            Fixture::Healthy,
            &CampaignSettings {
                seed: scheduled,
                artifact_dir: None,
            },
        )
        .unwrap_or_else(|error| panic!("scheduled seed {value} failed: {error}"));
        assert_eq!(manifest.exercised_cuts, all_cuts);
    }
}

fn mutated(scenario: &Scenario, edit: impl FnOnce(&mut Trace)) -> Assessment {
    let mut trace = run_twice(Fixture::Healthy, scenario).expect("deterministic fresh topologies");
    edit(&mut trace);
    check(scenario, &trace)
}

fn violated(assessment: Assessment) -> Failure {
    let Assessment::Violated(violation) = assessment else {
        panic!("the mutated history must violate a law, got {assessment:?}");
    };
    violation.failure
}

#[test]
fn an_admission_must_consume_the_oldest_delivered_copy_at_its_boot() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Admission(admission) = &mut row.observation {
                admission.packet = None;
            }
        }
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(failure.subject, Subject::Attempt(AttemptId(4)));
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Delivery));
}

#[test]
fn a_verified_reply_for_another_target_boot_cannot_complete_the_caller() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Outcome(outcome) = &mut row.observation
                && let CallerOutcome::Verified { binding, .. } = &mut outcome.outcome
            {
                binding.generation = binding.generation.wrapping_add(1);
            }
        }
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.subject, Subject::Attempt(AttemptId(4)));
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Verification)
    );
}

#[test]
fn a_typed_precondition_cannot_replace_an_outstanding_caller_outcome() {
    let scenario = one(Group::Lost);
    let attempt = AttemptId(4);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if matches!(&row.observation, Observation::Outcome(outcome) if outcome.attempt == attempt)
            {
                row.observation = Observation::Control(ControlRow::Inapplicable(
                    Inapplicable::NotOutstanding(attempt),
                ));
            }
        }
    }));
    assert_eq!(failure.law, Law::HistoryCompleteness);
    assert_eq!(failure.subject, Subject::Attempt(attempt));
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Row));
}

#[test]
fn a_due_copy_on_a_healthy_link_must_reach_its_live_session() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        let row = trace
            .rows
            .iter_mut()
            .find(|row| {
                matches!(&row.observation, Observation::Packet(packet)
                    if matches!(packet.event, PacketEvent::Delivered(_)))
            })
            .expect("the request is delivered");
        if let Observation::Packet(packet) = &mut row.observation {
            packet.event = PacketEvent::Dropped(DropCause::Scheduled);
        }
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.cut, Cut::Route);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Delivery));
}

#[test]
fn two_hosts_cannot_share_one_runtime_session() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        let json = serde_json::to_string(&*trace).expect("trace serializes");
        let shared = json.replace("\"sim-1-1\"", "\"sim-0-1\"");
        *trace = serde_json::from_str(&shared).expect("renamed trace parses");
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(failure.subject, Subject::Host(1));
    assert_eq!(failure.mismatch, Mismatch::Repeated(Milestone::Boot));
}

#[test]
fn an_authorization_refused_reply_leaves_the_request_open_for_expiry() {
    let mut schedule = Schedule::new();
    schedule.try_group(1, |schedule| {
        let attempt = schedule.attempt(0);
        let sent = schedule.submit(attempt, sequence(attempt));
        schedule.deliver(sent);
        schedule.push(Action::Admit(attempt));
        let reply = schedule.publish(attempt);
        schedule.deliver(reply);
        schedule.push(Action::Revoke(1));
        schedule.push(Action::AcceptReply(attempt));
        schedule.push(Action::Expire(attempt));
    });
    let scenario = schedule.scenario();
    let trace = run_twice(Fixture::Healthy, &scenario).expect("deterministic fresh topologies");
    let refused = trace.rows.iter().any(|row| {
        matches!(&row.observation, Observation::Outcome(outcome)
            if matches!(outcome.outcome, CallerOutcome::Authorization(_)))
    });
    assert!(
        refused,
        "the caller's authority refuses the reply: {trace:?}"
    );
    assert_eq!(
        check(&scenario, &trace),
        Assessment::Passed {
            exercised: BTreeSet::new()
        }
    );
}

#[test]
fn every_admission_stage_names_the_copy_its_turn_consumed() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Admission(admission) = &mut row.observation
                && admission.stage == Stage::Mailbox(Mailbox::Admitted)
            {
                admission.packet = None;
            }
        }
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Delivery));
}

#[test]
fn a_receiver_binding_for_another_actor_cannot_reserve_or_admit() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Admission(admission) = &mut row.observation
                && let Stage::Verified(binding) = &mut admission.stage
            {
                binding.generation = binding.generation.wrapping_add(1);
            }
        }
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(failure.subject, Subject::Attempt(AttemptId(4)));
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Verification)
    );
}

#[test]
fn a_completion_must_settle_the_attempt_whose_response_was_verified() {
    let scenario = one(Group::Reordered);
    let (first, second) = (AttemptId(4), AttemptId(5));
    let failure = violated(mutated(&scenario, |trace| {
        let completed = trace
            .rows
            .iter_mut()
            .find(|row| {
                matches!(&row.observation, Observation::Outcome(outcome)
                    if outcome.attempt == first && outcome.outcome == CallerOutcome::Completed)
            })
            .expect("the first attempt completes");
        if let Observation::Outcome(outcome) = &mut completed.observation {
            outcome.attempt = second;
        }
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.subject, Subject::Attempt(second));
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Outcome));
}

#[test]
fn a_staged_copy_needs_its_own_delivery_on_that_turn() {
    let scenario = one(Group::Lost);
    let failure = violated(mutated(&scenario, |trace| {
        let index = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Packet(packet)
                    if packet.event == PacketEvent::Dropped(DropCause::Scheduled))
            })
            .expect("the request is dropped");
        let mut staged = trace.rows[index].clone();
        if let Observation::Packet(packet) = &mut staged.observation {
            packet.event = PacketEvent::Staged {
                from: packet.from.clone(),
            };
        }
        trace.rows.insert(index + 1, staged);
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.mismatch, Mismatch::Missing(Milestone::Delivery));
}

#[test]
fn an_outstanding_expiry_is_answered_only_by_uncertainty() {
    let scenario = one(Group::Lost);
    let attempt = AttemptId(4);
    let replace = |replacement: Observation| {
        violated(mutated(&scenario, |trace| {
            for row in &mut trace.rows {
                if matches!(&row.observation, Observation::Outcome(outcome) if outcome.attempt == attempt)
                {
                    row.observation = replacement.clone();
                }
            }
        }))
    };
    let payload = replace(Observation::Outcome(OutcomeRow {
        attempt,
        boot: Boot {
            host: 0,
            session: "sim-0-1".to_owned(),
        },
        outcome: CallerOutcome::Payload,
    }));
    assert_eq!(payload.law, Law::OutcomeEvidence);
    assert_eq!(payload.subject, Subject::Attempt(attempt));
    assert_eq!(payload.mismatch, Mismatch::Conflicting(Milestone::Outcome));
    let foreign = replace(Observation::Control(ControlRow::Inapplicable(
        Inapplicable::NotOutstanding(AttemptId(99)),
    )));
    assert_eq!(foreign.law, Law::HistoryCompleteness);
    assert_eq!(foreign.subject, Subject::Attempt(attempt));
    assert_eq!(foreign.mismatch, Mismatch::Missing(Milestone::Row));
}

fn early_delivery() -> Scenario {
    let mut schedule = Schedule::new();
    schedule.try_group(1, |schedule| {
        let attempt = schedule.attempt(0);
        let sent = schedule.submit(attempt, sequence(attempt));
        schedule.network(
            sent,
            NetworkAction::Delay {
                until: Duration::from_secs(3),
            },
        );
        schedule.deliver(sent);
        schedule.tick_to(Duration::from_secs(3));
        schedule.deliver(sent);
        schedule.push(Action::Admit(attempt));
        let reply = schedule.publish(attempt);
        schedule.deliver(reply);
        schedule.push(Action::AcceptReply(attempt));
    });
    schedule.scenario()
}

#[test]
fn a_copy_delivered_before_its_due_time_violates_packet_accounting() {
    let scenario = early_delivery();
    assert_eq!(passed(&scenario), BTreeSet::from([Cut::Delay]));
    let deliveries: Vec<_> = scenario
        .actions
        .iter()
        .filter(|action| {
            matches!(
                action.action,
                Action::Network {
                    operation: NetworkAction::Deliver,
                    ..
                }
            )
        })
        .map(|action| action.id)
        .collect();
    let [early, late, ..] = deliveries.as_slice() else {
        panic!("two delivery attempts precede the reply");
    };
    let failure = violated(mutated(&scenario, |trace| {
        let arrived: Vec<TraceRow> = trace
            .rows
            .iter()
            .filter(|row| row.action == *late)
            .map(|row| TraceRow {
                action: *early,
                ..row.clone()
            })
            .collect();
        let refused: Vec<TraceRow> = trace
            .rows
            .iter()
            .filter(|row| row.action == *early)
            .map(|row| TraceRow {
                action: *late,
                ..row.clone()
            })
            .collect();
        let rows = mem::take(&mut trace.rows);
        let (mut arrived, mut refused) = (Some(arrived), Some(refused));
        for row in rows {
            if row.action == *early {
                trace.rows.extend(arrived.take().into_iter().flatten());
            } else if row.action == *late {
                trace.rows.extend(refused.take().into_iter().flatten());
            } else {
                trace.rows.push(row);
            }
        }
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.cut, Cut::Delay);
    assert_eq!(failure.action, *early);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Delivery));
}

#[test]
fn every_admission_stage_names_the_boot_of_its_turn() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Admission(admission) = &mut row.observation
                && admission.stage == Stage::Reserved
            {
                "sim-0-1".clone_into(&mut admission.boot.session);
                admission.boot.host = 0;
            }
        }
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Admission)
    );
}

fn final_outcome(scenario: &Scenario, edit: impl FnOnce(&mut Vec<TraceRow>, usize)) -> Failure {
    violated(mutated(scenario, |trace| {
        let index = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Outcome(outcome)
                    if outcome.outcome == CallerOutcome::Completed)
            })
            .expect("the request completes");
        edit(&mut trace.rows, index);
    }))
}

#[test]
fn a_verified_reply_needs_exactly_one_compatible_final_outcome() {
    let scenario = one(Group::Request);
    let missing = final_outcome(&scenario, |rows, index| {
        rows.remove(index);
    });
    assert_eq!(missing.law, Law::OutcomeEvidence);
    assert_eq!(missing.mismatch, Mismatch::Missing(Milestone::Outcome));
    let payload = final_outcome(&scenario, |rows, index| {
        if let Observation::Outcome(outcome) = &mut rows[index].observation {
            outcome.outcome = CallerOutcome::Payload;
        }
    });
    assert_eq!(payload.law, Law::OutcomeEvidence);
    assert_eq!(payload.mismatch, Mismatch::Conflicting(Milestone::Outcome));
}

#[test]
fn staging_endpoints_must_match_the_enqueued_copy() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Packet(packet) = &mut row.observation
                && let PacketEvent::Staged { from } = &mut packet.event
                && packet.to.host == 1
            {
                *from = packet.to.clone();
                packet.from = packet.to.clone();
            }
        }
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Enqueue));
}

#[test]
fn a_publication_must_discharge_what_the_receiver_owes() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        let index = trace
            .rows
            .iter()
            .position(|row| matches!(row.observation, Observation::Publication(_)))
            .expect("the receiver publishes its reply");
        let repeated = trace.rows[index].clone();
        trace.rows.insert(index + 1, repeated);
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.mismatch, Mismatch::Missing(Milestone::Publication));
}

/// Denials carry no attempt marker, so an equal outstanding binding may settle.
#[cfg(feature = "conformance")]
#[test]
fn an_equal_binding_may_settle_a_markerless_denial_for_another_attempt() {
    let mut schedule = Schedule::new();
    schedule.try_group(1, |schedule| {
        let (denied, settled) = (schedule.attempt(0), schedule.attempt(1));
        let sent = schedule.submit(denied, sequence(denied));
        schedule.submit(settled, sequence(denied));
        schedule.deliver(sent);
        schedule.push(Action::Revoke(1));
        schedule.push(Action::Admit(denied));
        let publication = schedule.push(Action::Publish(denied));
        schedule.deliver(PacketLabel {
            send: publication,
            copy: 0,
        });
        schedule.push(Action::AcceptReply(settled));
    });
    let scenario = schedule.scenario();
    let trace = run_twice(Fixture::Healthy, &scenario).expect("deterministic fresh topologies");
    let denied = trace.rows.iter().any(|row| {
        matches!(&row.observation, Observation::Outcome(outcome)
            if outcome.attempt == AttemptId(5) && outcome.outcome == CallerOutcome::Denied)
    });
    assert!(denied, "the caller settles the selected attempt: {trace:?}");
    assert_eq!(
        check(&scenario, &trace),
        Assessment::Passed {
            exercised: BTreeSet::from([Cut::Grant])
        }
    );
}

fn grouped(build: impl FnOnce(&mut Schedule)) -> Scenario {
    let mut schedule = Schedule::new();
    schedule.try_group(1, build);
    schedule.scenario()
}

#[test]
fn effect_pending_needs_an_admitted_unobserved_effect_at_that_boot() {
    let scenario = grouped(|schedule| {
        let attempt = schedule.attempt(0);
        schedule.request(attempt);
        schedule.push(Action::Read(1));
    });
    assert_eq!(passed(&scenario), BTreeSet::new());
    let read = scenario.actions.last().expect("authored read").id;
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if row.action == read {
                row.observation =
                    Observation::Control(ControlRow::Inapplicable(Inapplicable::EffectPending));
            }
        }
    }));
    assert_eq!(failure.law, Law::HistoryCompleteness);
    assert_eq!(failure.action, read);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Row));
}

#[test]
fn an_inbox_below_capacity_must_stage_its_delivery() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        let staged = trace
            .rows
            .iter_mut()
            .find_map(|row| match &mut row.observation {
                Observation::Packet(packet) => match &packet.event {
                    PacketEvent::Staged { from } => Some((from.clone(), packet)),
                    _ => None,
                },
                _ => None,
            })
            .expect("the request is staged");
        let (from, packet) = staged;
        packet.event = PacketEvent::InboxFull { from };
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Delivery));
}

#[test]
fn an_absent_copy_cannot_share_a_turn_with_its_admission() {
    let scenario = one(Group::Request);
    let attempt = AttemptId(4);
    let failure = violated(mutated(&scenario, |trace| {
        let index = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Admission(admission)
                    if admission.stage == Stage::Mailbox(Mailbox::Admitted))
            })
            .expect("the request is admitted");
        let mut absent = trace.rows[index].clone();
        if let Observation::Admission(admission) = &mut absent.observation {
            admission.stage = Stage::NotStaged;
            admission.packet = None;
        }
        trace.rows.insert(index + 1, absent);
    }));
    assert_eq!(failure.law, Law::HostOwnership);
    assert_eq!(failure.subject, Subject::Attempt(attempt));
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Admission)
    );
}

/// Two attempts share one binding; the first reply reaches the second's acceptance.
fn equal_bindings() -> Scenario {
    grouped(|schedule| {
        let (first, second) = (schedule.attempt(0), schedule.attempt(1));
        let sent = schedule.submit(first, sequence(first));
        schedule.submit(second, sequence(first));
        schedule.deliver(sent);
        schedule.push(Action::Admit(first));
        let reply = schedule.publish(first);
        schedule.deliver(reply);
        schedule.push(Action::AcceptReply(second));
    })
}

#[test]
fn a_reply_marker_mismatch_settles_only_as_payload() {
    let scenario = equal_bindings();
    let payload = run_twice(Fixture::Healthy, &scenario).expect("deterministic fresh topologies");
    let mismatch = payload.rows.iter().any(|row| {
        matches!(&row.observation, Observation::Outcome(outcome)
            if outcome.attempt == AttemptId(5) && outcome.outcome == CallerOutcome::Payload)
    });
    assert!(
        mismatch,
        "the host reports the marker mismatch: {payload:?}"
    );
    assert_eq!(passed(&scenario), BTreeSet::new());
    let failure = violated(mutated(&scenario, |trace| {
        for row in &mut trace.rows {
            if let Observation::Outcome(outcome) = &mut row.observation
                && outcome.outcome == CallerOutcome::Payload
            {
                outcome.outcome = CallerOutcome::Authorization("forged".to_owned());
            }
        }
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Outcome));
}

#[test]
fn uncertainty_cannot_answer_an_acceptance() {
    let scenario = one(Group::Request);
    let failure = violated(mutated(&scenario, |trace| {
        trace.rows.retain(|row| {
            !matches!(&row.observation, Observation::Outcome(outcome)
                if matches!(outcome.outcome, CallerOutcome::Verified { .. }))
        });
        for row in &mut trace.rows {
            if let Observation::Outcome(outcome) = &mut row.observation
                && outcome.outcome == CallerOutcome::Completed
            {
                outcome.outcome = CallerOutcome::Uncertain;
            }
        }
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Outcome));
}

#[test]
fn a_copy_of_a_dropped_packet_must_be_refused() {
    let scenario = grouped(|schedule| {
        let attempt = schedule.attempt(0);
        let sent = schedule.submit(attempt, sequence(attempt));
        schedule.network(sent, NetworkAction::Drop);
        schedule.copy(sent);
        schedule.push(Action::Expire(attempt));
    });
    assert_eq!(
        assess(Fixture::Healthy, &scenario),
        Assessment::Incomplete {
            missing: BTreeSet::from([Cut::Duplicate])
        },
        "the refused copy explains the missing duplicate"
    );
    let copy = scenario
        .actions
        .iter()
        .find(|action| matches!(action.action, Action::Copy { .. }))
        .expect("authored copy");
    let Action::Copy {
        original,
        duplicate,
    } = copy.action
    else {
        panic!("authored copy names its labels");
    };
    let failure = violated(mutated(&scenario, |trace| {
        let enqueued = trace
            .rows
            .iter()
            .find_map(|row| match &row.observation {
                Observation::Packet(packet) if packet.packet == original => Some(packet.clone()),
                _ => None,
            })
            .expect("the original was enqueued");
        for row in &mut trace.rows {
            if row.action == copy.id {
                row.observation = Observation::Packet(PacketRow {
                    packet: duplicate,
                    event: PacketEvent::Copied { original },
                    ..enqueued.clone()
                });
            }
        }
        trace.pending.push(duplicate);
    }));
    assert_eq!(failure.law, Law::PacketAccounting);
    assert_eq!(failure.action, copy.id);
    assert_eq!(failure.mismatch, Mismatch::Conflicting(Milestone::Copy));
}

#[cfg(feature = "conformance")]
#[test]
fn a_denial_for_another_binding_cannot_settle_the_selected_attempt() {
    let scenario = grouped(|schedule| {
        let (denied, other) = (schedule.attempt(0), schedule.attempt(1));
        let sent = schedule.submit(denied, sequence(denied));
        schedule.submit(other, sequence(other));
        schedule.deliver(sent);
        schedule.push(Action::Revoke(1));
        schedule.push(Action::Admit(denied));
        let publication = schedule.push(Action::Publish(denied));
        schedule.deliver(PacketLabel {
            send: publication,
            copy: 0,
        });
        schedule.push(Action::AcceptReply(other));
    });
    assert_eq!(passed(&scenario), BTreeSet::from([Cut::Grant]));
    let other = AttemptId(5);
    let failure = violated(mutated(&scenario, |trace| {
        let received = trace
            .rows
            .iter()
            .find_map(|row| match &row.observation {
                Observation::Admission(admission) => match &admission.stage {
                    Stage::Verified(binding) => Some(binding.clone()),
                    _ => None,
                },
                _ => None,
            })
            .expect("the receiver verified the denied request");
        let index = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Outcome(outcome)
                    if outcome.attempt == other)
            })
            .expect("the other attempt's acceptance is refused");
        let Observation::Outcome(refused) = trace.rows[index].observation.clone() else {
            panic!("an outcome row");
        };
        let binding = BindingRow {
            sequence: sequence(other),
            ..received
        };
        trace.rows[index].observation = Observation::Outcome(OutcomeRow {
            outcome: CallerOutcome::Verified {
                role: Role::Denial,
                binding,
            },
            ..refused.clone()
        });
        let denied = TraceRow {
            action: trace.rows[index].action,
            observation: Observation::Outcome(OutcomeRow {
                outcome: CallerOutcome::Denied,
                ..refused
            }),
        };
        trace.rows.insert(index + 1, denied);
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.subject, Subject::Attempt(other));
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Verification)
    );
}

fn admission_stages(scenario: &Scenario, edit: impl FnOnce(&mut Vec<TraceRow>, usize)) -> Failure {
    violated(mutated(scenario, |trace| {
        let verified = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Admission(admission)
                    if matches!(admission.stage, Stage::Verified(_)))
            })
            .expect("the receiver verifies the request");
        edit(&mut trace.rows, verified);
    }))
}

#[test]
fn admission_stages_follow_one_linear_order_to_a_final_stage() {
    let scenario = one(Group::Request);
    let refused_and_reserved = admission_stages(&scenario, |rows, verified| {
        let mut refused = rows[verified].clone();
        if let Observation::Admission(admission) = &mut refused.observation {
            admission.stage = Stage::Refused(Refusal::GrantRevoked);
        }
        rows.insert(verified + 1, refused);
    });
    assert_eq!(refused_and_reserved.law, Law::HostOwnership);
    assert_eq!(
        refused_and_reserved.mismatch,
        Mismatch::Conflicting(Milestone::Admission)
    );
    let unfinished = admission_stages(&scenario, |rows, verified| {
        let action = rows[verified].action;
        let mut index = 0;
        rows.retain(|row| {
            index += 1;
            index <= verified + 1
                || row.action != action
                || !matches!(row.observation, Observation::Admission(_))
        });
    });
    assert_eq!(unfinished.law, Law::HostOwnership);
    assert_eq!(unfinished.mismatch, Mismatch::Missing(Milestone::Admission));
}

#[test]
fn an_acceptance_verifies_one_response_for_its_outstanding_attempt() {
    let scenario = one(Group::Request);
    let failure = final_outcome(&scenario, |rows, completed| {
        let mut refused = rows[completed - 1].clone();
        if let Observation::Outcome(outcome) = &mut refused.observation {
            outcome.outcome = CallerOutcome::VerificationRefused(Verification::Binding);
        }
        rows.insert(completed - 1, refused);
    });
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Verification)
    );
}

#[cfg(feature = "conformance")]
#[test]
fn a_verification_for_another_attempt_cannot_answer_the_selected_acceptance() {
    let scenario = grouped(|schedule| {
        let (denied, other) = (schedule.attempt(0), schedule.attempt(1));
        let sent = schedule.submit(denied, sequence(denied));
        schedule.submit(other, sequence(other));
        schedule.deliver(sent);
        schedule.push(Action::Revoke(1));
        schedule.push(Action::Admit(denied));
        let publication = schedule.push(Action::Publish(denied));
        schedule.deliver(PacketLabel {
            send: publication,
            copy: 0,
        });
        schedule.push(Action::AcceptReply(other));
    });
    let (denied, other) = (AttemptId(4), AttemptId(5));
    let failure = violated(mutated(&scenario, |trace| {
        let received = trace
            .rows
            .iter()
            .find_map(|row| match &row.observation {
                Observation::Admission(admission) => match &admission.stage {
                    Stage::Verified(binding) => Some(binding.clone()),
                    _ => None,
                },
                _ => None,
            })
            .expect("the receiver verified the denied request");
        let index = trace
            .rows
            .iter()
            .position(|row| {
                matches!(&row.observation, Observation::Outcome(outcome) if outcome.attempt == other)
            })
            .expect("the other attempt's acceptance is refused");
        let Observation::Outcome(refused) = trace.rows[index].observation.clone() else {
            panic!("an outcome row");
        };
        trace.rows[index].observation = Observation::Outcome(OutcomeRow {
            attempt: denied,
            outcome: CallerOutcome::Verified {
                role: Role::Denial,
                binding: received,
            },
            ..refused.clone()
        });
        let settled = TraceRow {
            action: trace.rows[index].action,
            observation: Observation::Outcome(OutcomeRow {
                outcome: CallerOutcome::Denied,
                ..refused
            }),
        };
        trace.rows.insert(index + 1, settled);
    }));
    assert_eq!(failure.law, Law::OutcomeEvidence);
    assert_eq!(failure.subject, Subject::Attempt(denied));
    assert_eq!(
        failure.mismatch,
        Mismatch::Conflicting(Milestone::Verification)
    );
}
