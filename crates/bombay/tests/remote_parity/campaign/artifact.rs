//! Self-contained `CampaignReplay` JSON artifact persistence and environment contract
//! shared with the DevOps nightly campaign workflow (`#966`).

use std::env;
use std::fs;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use super::fault::FaultPlan;
use super::law::{CampaignTranscript, LawViolation};
use super::{CampaignSeed, LiveSeeds};

pub(super) const REPLAY_VERSION: u16 = 1;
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
    pub(super) plan: FaultPlan,
    pub(super) violation: LawViolation,
    pub(super) transcript: CampaignTranscript,
}

/// Errors returned while reading or writing a [`CampaignReplay`] artifact.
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
}

/// Parsed environment contract shared with CI (`#966`):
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
    #[must_use]
    pub(super) fn from_process() -> Self {
        Self::parse(
            env::var("BOMBAY_CAMPAIGN_SEED").ok().as_deref(),
            env::var("BOMBAY_CAMPAIGN_SIM_SEEDS").ok().as_deref(),
            env::var("BOMBAY_CAMPAIGN_LIVE").ok().as_deref(),
            env::var("BOMBAY_CAMPAIGN_ARTIFACT_DIR").ok().as_deref(),
            env::var("BOMBAY_CAMPAIGN_REPLAY").ok().as_deref(),
        )
    }

    #[must_use]
    pub(super) fn parse(
        seed: Option<&str>,
        sim_seeds: Option<&str>,
        live: Option<&str>,
        artifact_dir: Option<&str>,
        replay: Option<&str>,
    ) -> Self {
        let base_seed = seed.map_or(DEFAULT_CAMPAIGN_SEED, parse_u64_seed);
        let sim_seeds = sim_seeds.map_or(
            NonZeroU32::new(SIM_SEEDS_PER_CASE).expect("positive default SIM seed count"),
            |raw| {
                raw.trim()
                    .parse::<NonZeroU32>()
                    .expect("BOMBAY_CAMPAIGN_SIM_SEEDS must be a positive u32")
            },
        );
        let live_seeds = match live.map(str::trim) {
            None | Some("" | "pr") => LiveSeeds::PullRequest,
            Some("nightly") => LiveSeeds::Nightly,
            Some(other) => {
                panic!("BOMBAY_CAMPAIGN_LIVE must be 'pr' or 'nightly', got {other:?}")
            }
        };
        let artifact_dir = artifact_dir
            .filter(|raw| !raw.trim().is_empty())
            .map_or_else(|| PathBuf::from(DEFAULT_ARTIFACT_DIR), PathBuf::from);
        let replay_path = replay
            .filter(|raw| !raw.trim().is_empty())
            .map(PathBuf::from);
        Self {
            base_seed,
            sim_seeds,
            live_seeds,
            artifact_dir,
            replay_path,
        }
    }
}

fn parse_u64_seed(raw: &str) -> u64 {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16).expect("BOMBAY_CAMPAIGN_SEED hex must be a valid u64")
    } else {
        trimmed
            .parse::<u64>()
            .expect("BOMBAY_CAMPAIGN_SEED must be a valid u64")
    }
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
    let bytes = serde_json::to_vec_pretty(replay)?;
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
    let replay: CampaignReplay = serde_json::from_slice(&bytes)?;
    if replay.version != REPLAY_VERSION {
        return Err(ArtifactError::Version {
            found: replay.version,
            expected: REPLAY_VERSION,
        });
    }
    Ok(replay)
}

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII temporary directory removed on drop for self-contained artifact unit tests.
pub(super) struct ScopedTempDir {
    path: PathBuf,
}

impl ScopedTempDir {
    #[must_use]
    pub(super) fn create(prefix: &str) -> Self {
        let serial = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!("bombay-{prefix}-{}-{serial}", std::process::id()));
        fs::create_dir_all(&path).expect("create scoped temp dir");
        Self { path }
    }

    #[must_use]
    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScopedTempDir {
    fn drop(&mut self) {
        let _ignored = fs::remove_dir_all(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::super::fault::{HEAL_ALL_STEP, PlacedFault};
    use super::super::law::{
        Attempt, AttemptOrigin, CallId, CallerOutcome, CampaignLaw, CampaignMethod,
        ExpectedEpochSpec,
    };
    use super::super::{CampaignCase, Substrate};
    use super::*;

    #[test]
    fn campaign_env_parses_defaults_hex_seeds_and_live_modes() {
        let defaults = CampaignEnv::parse(None, None, None, None, None);
        assert_eq!(defaults.base_seed, DEFAULT_CAMPAIGN_SEED);
        assert_eq!(defaults.sim_seeds.get(), SIM_SEEDS_PER_CASE);
        assert_eq!(defaults.live_seeds, LiveSeeds::PullRequest);
        assert_eq!(defaults.live_seeds.seed_count(), LIVE_SEEDS_PR);
        assert_eq!(defaults.artifact_dir, PathBuf::from(DEFAULT_ARTIFACT_DIR));
        assert_eq!(defaults.replay_path, None);

        let nightly = CampaignEnv::parse(
            Some("0xdead_beef".replace('_', "").as_str()),
            Some("1024"),
            Some("nightly"),
            Some("custom/out"),
            Some("custom/fail.json"),
        );
        assert_eq!(nightly.base_seed, 0xdead_beef);
        assert_eq!(nightly.sim_seeds.get(), 1024);
        assert_eq!(nightly.live_seeds, LiveSeeds::Nightly);
        assert_eq!(nightly.live_seeds.seed_count(), LIVE_SEEDS_NIGHTLY);
        assert_eq!(nightly.artifact_dir, PathBuf::from("custom/out"));
        assert_eq!(nightly.replay_path, Some(PathBuf::from("custom/fail.json")));
    }

    #[test]
    fn read_replay_rejects_unsupported_artifact_version() {
        let seed = CampaignSeed {
            value: 7,
            case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
        };
        let plan = FaultPlan::new(vec![PlacedFault {
            at: HEAL_ALL_STEP,
            fault: super::super::fault::Fault::HealAll,
        }])
        .expect("valid plan");
        let replay = CampaignReplay {
            version: REPLAY_VERSION + 1,
            seed,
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
                    target: super::super::fault::Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Any,
                    method: CampaignMethod::Increment(1),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Completed(1),
                },
            },
        };
        let dir = ScopedTempDir::create("campaign-version-check");
        let written = write_replay(dir.path(), &replay).expect("write versioned replay");
        let err = read_replay(&written).expect_err("wrong version must fail");
        assert!(matches!(
            err,
            ArtifactError::Version {
                found: 2,
                expected: 1
            }
        ));
    }
}
