//! Self-contained `CampaignReplay` JSON artifact persistence and environment contract
//! shared with the DevOps nightly campaign workflow (`#966`).

use std::env;
use std::fs;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::fault::FaultPlan;
use super::law::{CampaignTranscript, ExpectedSubstrate, LawViolation};
use super::{CampaignSeed, LiveSeeds};

pub(super) const REPLAY_VERSION: u16 = 2;
pub(super) const DEFAULT_CAMPAIGN_SEED: u64 = 0x0486_ca11_5eed_0001;
pub(super) const SIM_SEEDS_PER_CASE: u32 = 128;
pub(super) const LIVE_SEEDS_PR: u32 = 1;
pub(super) const LIVE_SEEDS_NIGHTLY: u32 = 4;
pub(super) const DEFAULT_ARTIFACT_DIR: &str = "target/sim-campaign/remote";

/// Self-contained failing run artifact: replaying requires no RNG or seed state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CampaignReplay {
    pub(super) version: u16,
    pub(super) seed: CampaignSeed,
    pub(super) expected_substrate: ExpectedSubstrate,
    pub(super) plan: FaultPlan,
    pub(super) violation: LawViolation,
    pub(super) transcript: CampaignTranscript,
}

/// Errors returned while reading, writing, or configuring campaign artifacts.
#[derive(Debug, thiserror::Error)]
pub(super) enum ArtifactError {
    #[error("artifact io at {path}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("artifact json")]
    Json(#[from] serde_json::Error),
    #[error("artifact version {found} is not {expected}")]
    Version { found: u16, expected: u16 },
    #[error("invalid environment variable {var}: {detail}")]
    Env { var: &'static str, detail: String },
}

/// Raw unvalidated campaign environment inputs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RawCampaignEnv {
    pub(super) seed: Option<String>,
    pub(super) sim_seeds: Option<String>,
    pub(super) live: Option<String>,
    pub(super) artifact_dir: Option<String>,
    pub(super) replay: Option<String>,
}

/// Validated environment contract shared with CI (`#966`):
/// - `BOMBAY_CAMPAIGN_SEED` (`u64`, decimal or `0x` hex)
/// - `BOMBAY_CAMPAIGN_SIM_SEEDS` (`NonZeroU32`)
/// - `BOMBAY_CAMPAIGN_LIVE` (`pr` | `nightly`)
/// - `BOMBAY_CAMPAIGN_ARTIFACT_DIR` (default `target/sim-campaign/remote`)
/// - `BOMBAY_CAMPAIGN_REPLAY` (optional replay file path)
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CampaignEnv {
    pub(super) base_seed: u64,
    pub(super) sim_seeds: NonZeroU32,
    pub(super) live_seeds: LiveSeeds,
    pub(super) artifact_dir: PathBuf,
    pub(super) replay_path: Option<PathBuf>,
}

impl CampaignEnv {
    pub(super) fn from_process() -> Result<Self, ArtifactError> {
        Self::try_from(RawCampaignEnv {
            seed: env::var("BOMBAY_CAMPAIGN_SEED").ok(),
            sim_seeds: env::var("BOMBAY_CAMPAIGN_SIM_SEEDS").ok(),
            live: env::var("BOMBAY_CAMPAIGN_LIVE").ok(),
            artifact_dir: env::var("BOMBAY_CAMPAIGN_ARTIFACT_DIR").ok(),
            replay: env::var("BOMBAY_CAMPAIGN_REPLAY").ok(),
        })
    }
}

impl TryFrom<RawCampaignEnv> for CampaignEnv {
    type Error = ArtifactError;

    fn try_from(raw: RawCampaignEnv) -> Result<Self, Self::Error> {
        let base_seed = match raw.seed.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            None => DEFAULT_CAMPAIGN_SEED,
            Some(value) => parse_u64_seed(value)?,
        };
        let sim_seeds = match raw
            .sim_seeds
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None => NonZeroU32::new(SIM_SEEDS_PER_CASE).expect("positive default SIM seed count"),
            Some(value) => value
                .parse::<NonZeroU32>()
                .map_err(|err| ArtifactError::Env {
                    var: "BOMBAY_CAMPAIGN_SIM_SEEDS",
                    detail: format!("{value:?}: {err}"),
                })?,
        };
        let live_seeds = match raw.live.as_deref().map(str::trim) {
            None | Some("" | "pr") => LiveSeeds::PullRequest,
            Some("nightly") => LiveSeeds::Nightly,
            Some(other) => {
                return Err(ArtifactError::Env {
                    var: "BOMBAY_CAMPAIGN_LIVE",
                    detail: format!("expected 'pr' or 'nightly', got {other:?}"),
                });
            }
        };
        let artifact_dir = raw
            .artifact_dir
            .filter(|value| !value.trim().is_empty())
            .map_or_else(|| PathBuf::from(DEFAULT_ARTIFACT_DIR), PathBuf::from);
        let replay_path = raw
            .replay
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from);
        Ok(Self {
            base_seed,
            sim_seeds,
            live_seeds,
            artifact_dir,
            replay_path,
        })
    }
}

fn parse_u64_seed(trimmed: &str) -> Result<u64, ArtifactError> {
    let parsed = if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16)
    } else {
        trimmed.parse::<u64>()
    };
    parsed.map_err(|err| ArtifactError::Env {
        var: "BOMBAY_CAMPAIGN_SEED",
        detail: format!("{trimmed:?}: {err}"),
    })
}

/// Encode `replay` to pretty JSON bytes.
pub(super) fn encode_replay(replay: &CampaignReplay) -> Result<Vec<u8>, ArtifactError> {
    Ok(serde_json::to_vec_pretty(replay)?)
}

/// The only field every replay version shares.
#[derive(Deserialize)]
struct ReplayHeader {
    version: u16,
}

/// Version-check, then decode a [`CampaignReplay`] from JSON bytes.
pub(super) fn decode_replay(bytes: &[u8]) -> Result<CampaignReplay, ArtifactError> {
    let ReplayHeader { version } = serde_json::from_slice(bytes)?;
    if version != REPLAY_VERSION {
        return Err(ArtifactError::Version {
            found: version,
            expected: REPLAY_VERSION,
        });
    }
    Ok(serde_json::from_slice(bytes)?)
}

/// Persist `replay` under `dir` as `<case-slug>-<seed-hex>.json`.
pub(super) fn write_replay(dir: &Path, replay: &CampaignReplay) -> Result<PathBuf, ArtifactError> {
    fs::create_dir_all(dir).map_err(|source| ArtifactError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    let path = dir.join(format!(
        "{}-{:016x}.json",
        replay.seed.case.slug(),
        replay.seed.value
    ));
    let bytes = encode_replay(replay)?;
    fs::write(&path, bytes).map_err(|source| ArtifactError::Io {
        path: path.clone(),
        source,
    })?;
    Ok(path)
}

/// Read and validate a [`CampaignReplay`] artifact from `path`.
pub(super) fn read_replay(path: &Path) -> Result<CampaignReplay, ArtifactError> {
    let bytes = fs::read(path).map_err(|source| ArtifactError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    decode_replay(&bytes)
}

#[cfg(test)]
mod tests {
    use super::super::fault::{Fault, HEAL_ALL_STEP, Peer, PlacedFault};
    use super::super::law::{
        Attempt, AttemptOrigin, CallId, CallerOutcome, CampaignLaw, CampaignMethod,
        ExpectedEpochSpec,
    };
    use super::super::{CampaignCase, Substrate};
    use super::*;

    #[test]
    fn campaign_env_parses_defaults_hex_seeds_and_live_modes() {
        let defaults = CampaignEnv::try_from(RawCampaignEnv::default()).expect("defaults");
        assert_eq!(defaults.base_seed, DEFAULT_CAMPAIGN_SEED);
        assert_eq!(defaults.sim_seeds.get(), SIM_SEEDS_PER_CASE);
        assert_eq!(defaults.live_seeds, LiveSeeds::PullRequest);
        assert_eq!(defaults.live_seeds.seed_count(), LIVE_SEEDS_PR);
        assert_eq!(defaults.artifact_dir, PathBuf::from(DEFAULT_ARTIFACT_DIR));
        assert_eq!(defaults.replay_path, None);

        let nightly = CampaignEnv::try_from(RawCampaignEnv {
            seed: Some(String::from("0xdeadbeef")),
            sim_seeds: Some(String::from("1024")),
            live: Some(String::from("nightly")),
            artifact_dir: Some(String::from("custom/out")),
            replay: Some(String::from("custom/fail.json")),
        })
        .expect("nightly env");
        assert_eq!(nightly.base_seed, 0xdead_beef);
        assert_eq!(nightly.sim_seeds.get(), 1024);
        assert_eq!(nightly.live_seeds, LiveSeeds::Nightly);
        assert_eq!(nightly.live_seeds.seed_count(), LIVE_SEEDS_NIGHTLY);
        assert_eq!(nightly.artifact_dir, PathBuf::from("custom/out"));
        assert_eq!(nightly.replay_path, Some(PathBuf::from("custom/fail.json")));
    }

    #[test]
    fn campaign_env_rejects_invalid_values() {
        let bad_seed = CampaignEnv::try_from(RawCampaignEnv {
            seed: Some(String::from("not-a-seed")),
            ..RawCampaignEnv::default()
        });
        assert!(matches!(
            bad_seed,
            Err(ArtifactError::Env {
                var: "BOMBAY_CAMPAIGN_SEED",
                ..
            })
        ));
        let bad_count = CampaignEnv::try_from(RawCampaignEnv {
            sim_seeds: Some(String::from("0")),
            ..RawCampaignEnv::default()
        });
        assert!(matches!(
            bad_count,
            Err(ArtifactError::Env {
                var: "BOMBAY_CAMPAIGN_SIM_SEEDS",
                ..
            })
        ));
        let bad_live = CampaignEnv::try_from(RawCampaignEnv {
            live: Some(String::from("weekly")),
            ..RawCampaignEnv::default()
        });
        assert!(matches!(
            bad_live,
            Err(ArtifactError::Env {
                var: "BOMBAY_CAMPAIGN_LIVE",
                ..
            })
        ));
    }

    #[test]
    fn decode_replay_names_the_version_of_an_older_shape() {
        assert!(matches!(
            decode_replay(br#"{"version":1,"seed":"an older shape"}"#),
            Err(ArtifactError::Version {
                found: 1,
                expected: REPLAY_VERSION
            })
        ));
    }

    #[test]
    fn read_replay_rejects_unsupported_artifact_version() {
        let seed = CampaignSeed {
            value: 7,
            case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
        };
        let plan = FaultPlan::new(vec![PlacedFault {
            at: HEAL_ALL_STEP,
            fault: Fault::HealAll,
        }])
        .expect("valid plan");
        let replay = CampaignReplay {
            version: REPLAY_VERSION + 1,
            seed,
            expected_substrate: ExpectedSubstrate::Sim,
            plan,
            violation: LawViolation {
                law: CampaignLaw::FaultsExercised,
                seed,
                detail: String::from("synthetic"),
            },
            transcript: CampaignTranscript {
                seed,
                substrate: Substrate::DeterministicSim,
                attempts: Vec::new(),
                timeline: Vec::new(),
                refusals: Vec::new(),
                durable_after_recovery: Vec::new(),
                wakes: Vec::new(),
                exercised_plan: Vec::new(),
                sim_only_skipped: Vec::new(),
                recovery_probe: Attempt {
                    call: CallId(1),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Any,
                    method: CampaignMethod::Increment(1),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Completed(1),
                },
            },
        };
        let bytes = encode_replay(&replay).expect("encode versioned replay");
        let err = decode_replay(&bytes).expect_err("wrong version must fail");
        assert!(matches!(
            err,
            ArtifactError::Version {
                found: 3,
                expected: 2
            }
        ));
    }

    #[cfg(feature = "durable")]
    #[test]
    fn write_and_read_replay_roundtrip_on_disk() {
        let seed = CampaignSeed {
            value: 8,
            case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
        };
        let plan = FaultPlan::new(vec![PlacedFault {
            at: HEAL_ALL_STEP,
            fault: Fault::HealAll,
        }])
        .expect("valid plan");
        let replay = CampaignReplay {
            version: REPLAY_VERSION,
            seed,
            expected_substrate: ExpectedSubstrate::Sim,
            plan,
            violation: LawViolation {
                law: CampaignLaw::FaultsExercised,
                seed,
                detail: String::from("disk roundtrip"),
            },
            transcript: CampaignTranscript {
                seed,
                substrate: Substrate::DeterministicSim,
                attempts: Vec::new(),
                timeline: Vec::new(),
                refusals: Vec::new(),
                durable_after_recovery: Vec::new(),
                wakes: Vec::new(),
                exercised_plan: Vec::new(),
                sim_only_skipped: Vec::new(),
                recovery_probe: Attempt {
                    call: CallId(1),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Any,
                    method: CampaignMethod::Increment(1),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Completed(1),
                },
            },
        };
        let dir = bombay_durable_drivers::tempdir().expect("create tempdir");
        let written = write_replay(dir.path(), &replay).expect("write replay");
        let loaded = read_replay(&written).expect("read replay");
        assert_eq!(loaded, replay);
    }
}
