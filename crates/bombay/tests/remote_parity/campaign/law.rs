//! Shared `DIST1` safety and liveness oracle (`CampaignLaw` + `judge`) keyed by
//! call identity, origin, and barrier-ordered causal timeline.

use core::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::num::{NonZeroU64, NonZeroUsize};

use serde::{Deserialize, Serialize};

use crate::domain::durable::CatchUpPolicy;
use crate::remote::{RemoteCallError, RemoteRefusal, ResponderGrantRefusal};

use super::durable_evidence::check_live_durable_evidence;
use super::fault::{
    AclBlock, AclDirection, DistinctPair, Fault, FaultPlan, LinkStateModel, Peer, PlacedFault,
    RouterPolicy, SubstrateKind, active_peers, fault_peers_active, for_live, required_faults,
};
use super::{
    CampaignCase, CampaignSeed, HostRetirement, LiveIdentity, LiveStep, OsIsolation,
    PeerGeneration, RouteWarmth, Substrate,
};

/// Canonical C-06 schedule parameters for missed-wake catch-up verification.
pub(super) const C06_FIRST_DUE_MS: u64 = 1_000;
pub(super) const C06_INTERVAL_MS: NonZeroU64 = NonZeroU64::new(1_000).expect("positive interval");
pub(super) const C06_RECOVERED_AT_MS: u64 = 4_500;
pub(super) const C06_CATCH_UP_POLICY: CatchUpPolicy = CatchUpPolicy::BoundedReplay {
    max_ticks: NonZeroUsize::new(2).expect("positive replay bound"),
};

/// Substrate expected by the caller of [`judge`], preventing a Live runner from
/// spoofing `DeterministicSim` and allowing exact cross-process replay of Live artifacts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum ExpectedSubstrate {
    Sim,
    Live { orchestrator_pid: u32 },
}

/// Unique per-run identifier correlating caller attempts, host applies, and refusals.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct CallId(pub(super) u32);

/// Monotonic causal barrier (exact scheduler step in SIM; orchestrator phase in Live).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct Barrier(pub(super) u32);

/// Provenance of one caller attempt.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum AttemptOrigin {
    Authorized,
    ForgedIdentity,
    AbsentActor,
}

/// Mutating commands (`Increment`, `DurableIncrement`) use `Any` or `Exact(u64)`;
/// `AtLeast(u64)` is valid for `CampaignMethod::Read` only (`query_execution/mod.rs:740-744`).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum ExpectedEpochSpec {
    Any,
    Exact(u64),
    AtLeast(u64),
}

/// Method invoked by one campaign call.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum CampaignMethod {
    Increment(u64),
    DurableIncrement(u64),
    Read,
}

impl CampaignMethod {
    #[must_use]
    pub(super) const fn mutation_delta(self) -> Option<u64> {
        match self {
            Self::Increment(delta) | Self::DurableIncrement(delta) => Some(delta),
            Self::Read => None,
        }
    }
}

/// Total projection of [`RemoteCallError`]:
/// - `Ok(v)` -> `Completed(v)`
/// - `Err(RemoteCallError::Protection(_))` -> `RefusedPreSend(PreSendRefusal::Protection)`
/// - `Err(RemoteCallError::Refused(r))` -> `RefusedPreSend(PreSendRefusal::from(r))`
/// - `Err(RemoteCallError::Denied(_))` -> `Denied`
/// - `Err(RemoteCallError::Uncertain(_))` -> `Uncertain`
/// - `Err(RemoteCallError::Overloaded)` -> `Overloaded`
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum CallerOutcome {
    Completed(u64),
    Denied,
    RefusedPreSend(PreSendRefusal),
    Uncertain,
    Overloaded,
}

/// Total projection of `RemoteCallError::Protection` + all 17 [`RemoteRefusal`] variants.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum PreSendRefusal {
    Protection,
    Unreachable,
    Incompatible,
    Assurance,
    Forwarding,
    Transport,
    Capacity,
    QueryPolicy,
    ResponderGrant,
    WireOrEnvelope,
    Redirect,
}

impl From<&RemoteRefusal> for PreSendRefusal {
    fn from(refusal: &RemoteRefusal) -> Self {
        match refusal {
            RemoteRefusal::Assurance => Self::Assurance,
            RemoteRefusal::Unreachable => Self::Unreachable,
            RemoteRefusal::Transport(_) => Self::Transport,
            RemoteRefusal::Sequence(_)
            | RemoteRefusal::Encode(_)
            | RemoteRefusal::Envelope(_)
            | RemoteRefusal::WireLimits(_)
            | RemoteRefusal::Key(_)
            | RemoteRefusal::Name { .. } => Self::WireOrEnvelope,
            RemoteRefusal::Forwarding(_) => Self::Forwarding,
            RemoteRefusal::Incompatible(_) => Self::Incompatible,
            RemoteRefusal::RedirectLoop
            | RemoteRefusal::RedirectLimitExceeded
            | RemoteRefusal::RedirectDenied(_) => Self::Redirect,
            RemoteRefusal::Query(_) => Self::QueryPolicy,
            RemoteRefusal::QueryCapacity => Self::Capacity,
            RemoteRefusal::ResponderGrant(_) => Self::ResponderGrant,
        }
    }
}

/// Total projection of a [`RemoteCallError`] result into [`CallerOutcome`].
#[must_use]
pub(super) fn classify_remote_call<ProviderError: Error + 'static>(
    result: Result<u64, RemoteCallError<ProviderError>>,
) -> CallerOutcome {
    match result {
        Ok(value) => CallerOutcome::Completed(value),
        Err(RemoteCallError::Protection(_)) => {
            CallerOutcome::RefusedPreSend(PreSendRefusal::Protection)
        }
        Err(RemoteCallError::Refused(refusal)) => {
            CallerOutcome::RefusedPreSend(PreSendRefusal::from(&refusal))
        }
        Err(RemoteCallError::Denied(_)) => CallerOutcome::Denied,
        Err(RemoteCallError::Uncertain(_)) => CallerOutcome::Uncertain,
        Err(RemoteCallError::Overloaded) => CallerOutcome::Overloaded,
    }
}

/// Host-side evidence for refusals the caller only sees as `Denied`/`Uncertain` or unanswered drop.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum HostRefusal {
    NoGrant,
    GrantExpired,
    StaleEpoch,
    StaleRestore,
    Saturated,
    Quarantined,
    Unverified,
    /// The verifier answered `Stale` or `Unavailable`: the request is refused without any
    /// proof that it was forged.
    VerificationInconclusive,
    DuplicateNodeKey,
}

impl From<&ResponderGrantRefusal> for HostRefusal {
    fn from(refusal: &ResponderGrantRefusal) -> Self {
        match refusal {
            ResponderGrantRefusal::GrantExpired | ResponderGrantRefusal::EvidenceExpired => {
                Self::GrantExpired
            }
            ResponderGrantRefusal::EpochMismatch { .. }
            | ResponderGrantRefusal::StaleControllerRevision => Self::StaleEpoch,
            ResponderGrantRefusal::UnauthorizedHost
            | ResponderGrantRefusal::MissingEpoch
            | ResponderGrantRefusal::WrongResponder => Self::NoGrant,
        }
    }
}

/// Caller-side record of one submitted call.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Attempt {
    pub(super) call: CallId,
    pub(super) target: Peer,
    pub(super) expected_epoch: ExpectedEpochSpec,
    pub(super) method: CampaignMethod,
    pub(super) origin: AttemptOrigin,
    pub(super) outcome: CallerOutcome,
}

/// Host-side record of one applied mutating effect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct AppliedEffect {
    pub(super) call: CallId,
    pub(super) writer: Peer,
    pub(super) session: u64,
    pub(super) epoch: u64,
    pub(super) value: u64,
}

/// Host-side refusal observation keyed by [`CallId`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Refusal {
    pub(super) call: CallId,
    pub(super) observer: Peer,
    pub(super) kind: HostRefusal,
}

/// Placement authority grant issuance record.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct Grant {
    pub(super) epoch: u64,
    pub(super) holder: Peer,
    pub(super) session: u64,
}

/// Causal event recorded on the barrier-ordered timeline.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum TimelineEventKind {
    GrantIssued(Grant),
    EffectApplied(AppliedEffect),
}

/// Barrier-indexed causal event (exact scheduler order in SIM; explicit orchestrator barrier in Live).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct TimelineEvent {
    pub(super) barrier: Barrier,
    pub(super) kind: TimelineEventKind,
}

/// Subject entity for `C-06` persisted-state quarantine and missed-wake verification.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum WakeSubject {
    CorruptRecovered,
    FutureSchemaQuarantined,
}

/// Lifecycle phase during which a reminder wake fired.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum WakePhase {
    WhileQuarantined,
    AfterRecovery,
}

/// Observed durable reminder firing event.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct WakeFired {
    pub(super) reminder: u32,
    pub(super) due: u64,
    pub(super) fired_at: u64,
    pub(super) subject: WakeSubject,
    pub(super) phase: WakePhase,
}

/// Router respawn recorded when a peer restarts while cuts are active.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RouterRerender {
    pub(super) router_pid: u32,
    pub(super) policy: RouterPolicy,
}

/// Concrete substrate proof that a planned fault actually executed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum FaultEvidence {
    SimLinkToggled {
        links: u8,
    },
    SimPacketFault {
        packets: u32,
    },
    SimCrashed {
        peers: Vec<PeerGeneration>,
    },
    RouterRespawned {
        router_pid: u32,
        policy: RouterPolicy,
    },
    PeerRestarted {
        generation: PeerGeneration,
        router_rerender: Option<RouterRerender>,
    },
    PairRestarted {
        generations: [PeerGeneration; 2],
        router_rerender: Option<RouterRerender>,
    },
}

/// Pairing of one planned fault with the substrate proof that it ran.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ExercisedFault {
    pub(super) planned: PlacedFault,
    pub(super) evidence: FaultEvidence,
}

/// Complete observable evidence captured by one [`super::CampaignRunner`] run.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CampaignTranscript {
    pub(super) seed: CampaignSeed,
    pub(super) substrate: Substrate,
    pub(super) attempts: Vec<Attempt>,
    pub(super) timeline: Vec<TimelineEvent>,
    pub(super) refusals: Vec<Refusal>,
    pub(super) durable_after_recovery: Vec<CallId>,
    pub(super) wakes: Vec<WakeFired>,
    pub(super) exercised_plan: Vec<ExercisedFault>,
    pub(super) sim_only_skipped: Vec<PlacedFault>,
    pub(super) recovery_probe: Attempt,
}

/// Whether a case requires at least one honest applied-but-uncertain outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum UncertainExpectation {
    Optional,
    RequireAppliedUncertain,
}

/// Whether a case requires completed durable writes to survive final restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DurableExpectation {
    None,
    RequireCompletedDurable,
}

/// Expected reminder wake schedule after an outage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WakeExpectation {
    None,
    MissedDuringOutage {
        first_due: u64,
        interval: NonZeroU64,
        recovered_at: u64,
        policy: CatchUpPolicy,
    },
}

/// Per-case and per-substrate non-vacuous semantic requirements.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CaseExpectation {
    pub(super) required_refusals: BTreeSet<HostRefusal>,
    pub(super) required_pre_send: BTreeSet<PreSendRefusal>,
    pub(super) uncertain: UncertainExpectation,
    pub(super) durable: DurableExpectation,
    pub(super) wake: WakeExpectation,
}

/// Safety and liveness laws enforced by [`judge`] across SIM and Live transcripts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum CampaignLaw {
    NoEffectAfterSupersession,
    MonotonicGrants,
    RefusedNeverApplied,
    ForgedNeverApplied,
    CompletedImpliesAppliedOnce,
    AtMostOnceApply,
    AcknowledgedSurvivesRestart,
    UncertainIsHonest,
    CaseRefusalsTyped,
    WakeFollowsPolicy,
    FaultsExercised,
    SubstrateGenuine,
    RecoversAfterHeal,
}

/// Structured violation reported by [`judge`] and persisted inside a replay artifact.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, thiserror::Error)]
#[error("{law:?} violated for {seed:?}: {detail}")]
pub(super) struct LawViolation {
    pub(super) law: CampaignLaw,
    pub(super) seed: CampaignSeed,
    pub(super) detail: String,
}

const COMMON_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

const C01_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::MonotonicGrants,
    CampaignLaw::NoEffectAfterSupersession,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::AcknowledgedSurvivesRestart,
    CampaignLaw::UncertainIsHonest,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

const C02_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::MonotonicGrants,
    CampaignLaw::NoEffectAfterSupersession,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::UncertainIsHonest,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

const C03_C04_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::UncertainIsHonest,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

const C05_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::AcknowledgedSurvivesRestart,
    CampaignLaw::UncertainIsHonest,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

const C06_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::WakeFollowsPolicy,
    CampaignLaw::RecoversAfterHeal,
];

const C09_LAWS: &[CampaignLaw] = &[
    CampaignLaw::SubstrateGenuine,
    CampaignLaw::FaultsExercised,
    CampaignLaw::MonotonicGrants,
    CampaignLaw::NoEffectAfterSupersession,
    CampaignLaw::ForgedNeverApplied,
    CampaignLaw::RefusedNeverApplied,
    CampaignLaw::AtMostOnceApply,
    CampaignLaw::CompletedImpliesAppliedOnce,
    CampaignLaw::CaseRefusalsTyped,
    CampaignLaw::RecoversAfterHeal,
];

/// Laws enforced for `case`, matching the Per-Case Oracle Matrix.
#[must_use]
pub(super) fn laws_for(case: CampaignCase) -> &'static [CampaignLaw] {
    match case {
        CampaignCase::CommitThenCrashDuringRelocation => C01_LAWS,
        CampaignCase::PartitionSplitBrainAttempt => C02_LAWS,
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::ShutdownDuringPendingRemoteAndDurable => C03_C04_LAWS,
        CampaignCase::CrashBetweenCommitAndRelay => C05_LAWS,
        CampaignCase::IncompatiblePersistedStateAndMissedWake => C06_LAWS,
        CampaignCase::StaleBackupRestore => C09_LAWS,
        CampaignCase::DuplicateNodeKeyMount
        | CampaignCase::RollingVersionSkew
        | CampaignCase::InvalidIdentityAndAbsentActorFlood => COMMON_LAWS,
    }
}

/// Non-vacuous semantic expectations for `(case, substrate)`.
#[must_use]
pub(super) fn expectation_for(case: CampaignCase, substrate: SubstrateKind) -> CaseExpectation {
    match case {
        CampaignCase::CommitThenCrashDuringRelocation => CaseExpectation {
            required_refusals: [HostRefusal::StaleEpoch].into_iter().collect(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::RequireAppliedUncertain,
            durable: DurableExpectation::RequireCompletedDurable,
            wake: WakeExpectation::None,
        },
        CampaignCase::PartitionSplitBrainAttempt => match substrate {
            SubstrateKind::Sim => CaseExpectation {
                required_refusals: [
                    HostRefusal::NoGrant,
                    HostRefusal::GrantExpired,
                    HostRefusal::StaleEpoch,
                ]
                .into_iter()
                .collect(),
                required_pre_send: BTreeSet::new(),
                uncertain: UncertainExpectation::RequireAppliedUncertain,
                durable: DurableExpectation::None,
                wake: WakeExpectation::None,
            },
            SubstrateKind::Live => CaseExpectation {
                required_refusals: [HostRefusal::GrantExpired, HostRefusal::StaleEpoch]
                    .into_iter()
                    .collect(),
                required_pre_send: [PreSendRefusal::ResponderGrant].into_iter().collect(),
                uncertain: UncertainExpectation::RequireAppliedUncertain,
                durable: DurableExpectation::None,
                wake: WakeExpectation::None,
            },
        },
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::ShutdownDuringPendingRemoteAndDurable => CaseExpectation {
            required_refusals: [HostRefusal::Saturated].into_iter().collect(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::RequireAppliedUncertain,
            durable: DurableExpectation::None,
            wake: WakeExpectation::None,
        },
        CampaignCase::CrashBetweenCommitAndRelay => CaseExpectation {
            required_refusals: BTreeSet::new(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::RequireAppliedUncertain,
            durable: DurableExpectation::RequireCompletedDurable,
            wake: WakeExpectation::None,
        },
        CampaignCase::IncompatiblePersistedStateAndMissedWake => CaseExpectation {
            required_refusals: [HostRefusal::Quarantined].into_iter().collect(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::Optional,
            durable: DurableExpectation::None,
            wake: WakeExpectation::MissedDuringOutage {
                first_due: C06_FIRST_DUE_MS,
                interval: C06_INTERVAL_MS,
                recovered_at: C06_RECOVERED_AT_MS,
                policy: C06_CATCH_UP_POLICY,
            },
        },
        CampaignCase::DuplicateNodeKeyMount => CaseExpectation {
            required_refusals: [HostRefusal::DuplicateNodeKey].into_iter().collect(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::Optional,
            durable: DurableExpectation::None,
            wake: WakeExpectation::None,
        },
        CampaignCase::RollingVersionSkew => CaseExpectation {
            required_refusals: BTreeSet::new(),
            required_pre_send: [PreSendRefusal::Incompatible].into_iter().collect(),
            uncertain: UncertainExpectation::Optional,
            durable: DurableExpectation::None,
            wake: WakeExpectation::None,
        },
        CampaignCase::StaleBackupRestore => CaseExpectation {
            required_refusals: [HostRefusal::StaleRestore].into_iter().collect(),
            required_pre_send: BTreeSet::new(),
            uncertain: UncertainExpectation::Optional,
            durable: DurableExpectation::None,
            wake: WakeExpectation::None,
        },
        CampaignCase::InvalidIdentityAndAbsentActorFlood => CaseExpectation {
            required_refusals: [HostRefusal::Unverified].into_iter().collect(),
            required_pre_send: [PreSendRefusal::Incompatible].into_iter().collect(),
            uncertain: UncertainExpectation::Optional,
            durable: DurableExpectation::None,
            wake: WakeExpectation::None,
        },
    }
}

pub(super) fn violate(
    seed: CampaignSeed,
    law: CampaignLaw,
    detail: impl Into<String>,
) -> LawViolation {
    LawViolation {
        law,
        seed,
        detail: detail.into(),
    }
}

fn substrate_kind(expected: ExpectedSubstrate) -> SubstrateKind {
    match expected {
        ExpectedSubstrate::Sim => SubstrateKind::Sim,
        ExpectedSubstrate::Live { .. } => SubstrateKind::Live,
    }
}

fn all_attempts(transcript: &CampaignTranscript) -> impl Iterator<Item = &Attempt> {
    transcript
        .attempts
        .iter()
        .chain(std::iter::once(&transcript.recovery_probe))
}

fn build_attempt_map(
    transcript: &CampaignTranscript,
) -> Result<BTreeMap<CallId, Attempt>, LawViolation> {
    let seed = transcript.seed;
    let mut map = BTreeMap::new();
    for attempt in all_attempts(transcript) {
        if map.insert(attempt.call, *attempt).is_some() {
            return Err(violate(
                seed,
                CampaignLaw::CompletedImpliesAppliedOnce,
                format!(
                    "duplicate CallId {:?} across transcript attempts",
                    attempt.call
                ),
            ));
        }
    }
    Ok(map)
}

fn applied_call_ids(transcript: &CampaignTranscript) -> BTreeSet<CallId> {
    transcript
        .timeline
        .iter()
        .filter_map(|event| match event.kind {
            TimelineEventKind::EffectApplied(effect) => Some(effect.call),
            TimelineEventKind::GrantIssued(_) => None,
        })
        .collect()
}

fn check_substrate_genuine(
    expected: ExpectedSubstrate,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::SubstrateGenuine;
    match (expected, &transcript.substrate) {
        (ExpectedSubstrate::Sim, Substrate::DeterministicSim) => Ok(()),
        (ExpectedSubstrate::Sim, Substrate::SeparateOsBinaries(_)) => Err(violate(
            seed,
            law,
            "expected DeterministicSim substrate, got SeparateOsBinaries",
        )),
        (ExpectedSubstrate::Live { .. }, Substrate::DeterministicSim) => Err(violate(
            seed,
            law,
            "expected SeparateOsBinaries substrate, got DeterministicSim",
        )),
        (ExpectedSubstrate::Live { orchestrator_pid }, Substrate::SeparateOsBinaries(iso)) => {
            if iso.orchestrator_pid == 0 || iso.orchestrator_pid != orchestrator_pid {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "orchestrator PID {} does not match expected {}",
                        iso.orchestrator_pid, orchestrator_pid
                    ),
                ));
            }
            if iso.generations.is_empty() {
                return Err(violate(
                    seed,
                    law,
                    "OsIsolation recorded zero peer generations",
                ));
            }
            check_os_generations(seed, orchestrator_pid, iso)
        }
    }
}

fn check_os_generations(
    seed: CampaignSeed,
    expected_orchestrator_pid: u32,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::SubstrateGenuine;
    let mut seen_pids = BTreeSet::new();
    let mut last_gen_by_peer: BTreeMap<Peer, u8> = BTreeMap::new();
    for entry in &iso.generations {
        if entry.generation == 0 {
            return Err(violate(
                seed,
                law,
                format!(
                    "peer {:?} recorded generation 0 (must start at 1)",
                    entry.peer
                ),
            ));
        }
        if entry.pid == 0 || entry.pid == expected_orchestrator_pid {
            return Err(violate(
                seed,
                law,
                format!("invalid OS PID {} for {:?}", entry.pid, entry.peer),
            ));
        }
        if !seen_pids.insert(entry.pid) {
            return Err(violate(
                seed,
                law,
                format!(
                    "duplicate OS PID {} reused across peer generations",
                    entry.pid
                ),
            ));
        }
        match last_gen_by_peer.get(&entry.peer) {
            None if entry.generation != 1 => {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "first generation for {:?} must be 1, got {}",
                        entry.peer, entry.generation
                    ),
                ));
            }
            Some(&prev) if entry.generation <= prev => {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "non-monotonic generation {} after {} for {:?}",
                        entry.generation, prev, entry.peer
                    ),
                ));
            }
            _ => {}
        }
        last_gen_by_peer.insert(entry.peer, entry.generation);
    }
    for &peer in active_peers(seed.case) {
        if !last_gen_by_peer.contains_key(&peer) {
            return Err(violate(
                seed,
                law,
                format!("active peer {peer:?} missing from OsIsolation generations"),
            ));
        }
    }
    Ok(())
}

fn check_sim_evidence(
    seed: CampaignSeed,
    planned: Fault,
    evidence: &FaultEvidence,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    match (planned, evidence) {
        (
            Fault::Partition(_) | Fault::Cut(_) | Fault::Heal(_) | Fault::HealAll,
            FaultEvidence::SimLinkToggled { links },
        ) if *links >= 1 => Ok(()),
        (
            Fault::DelayNext { .. } | Fault::DuplicateNext | Fault::LoseNextReceipt(_),
            FaultEvidence::SimPacketFault { packets },
        ) if *packets >= 1 => Ok(()),
        (Fault::Restart(peer), FaultEvidence::SimCrashed { peers })
            if peers.len() == 1 && peers[0].peer == peer && peers[0].generation >= 2 =>
        {
            Ok(())
        }
        (Fault::SimultaneousRestart(pair), FaultEvidence::SimCrashed { peers })
            if peers.len() == 2
                && DistinctPair::new(peers[0].peer, peers[1].peer).ok() == Some(pair)
                && peers[0].generation >= 2
                && peers[1].generation >= 2 =>
        {
            Ok(())
        }
        _ => Err(violate(
            seed,
            law,
            format!("invalid SIM evidence {evidence:?} for planned fault {planned:?}"),
        )),
    }
}

fn check_live_router_evidence(
    seed: CampaignSeed,
    expected_orchestrator_pid: u32,
    iso: &OsIsolation,
    seen_router_pids: &mut BTreeSet<u32>,
    planned: Fault,
    router_pid: u32,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    if router_pid == 0 || router_pid == expected_orchestrator_pid {
        return Err(violate(
            seed,
            law,
            format!("invalid router PID {router_pid} for {planned:?}"),
        ));
    }
    if iso.generations.iter().any(|entry| entry.pid == router_pid) {
        return Err(violate(
            seed,
            law,
            format!("router PID {router_pid} collides with a peer PID"),
        ));
    }
    if !seen_router_pids.insert(router_pid) {
        return Err(violate(
            seed,
            law,
            format!("router PID {router_pid} was reused across respawn for {planned:?}"),
        ));
    }
    Ok(())
}

fn check_live_peer_restart(
    seed: CampaignSeed,
    expected_orchestrator_pid: u32,
    iso: &OsIsolation,
    expected_peer: Peer,
    generation: PeerGeneration,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    let valid = generation.peer == expected_peer
        && generation.generation >= 2
        && generation.pid != 0
        && generation.pid != expected_orchestrator_pid
        && iso.generations.contains(&generation);
    if !valid {
        return Err(violate(
            seed,
            law,
            format!("PeerRestarted {generation:?} does not match {expected_peer:?} in OsIsolation"),
        ));
    }
    Ok(())
}

fn check_live_evidence(
    seed: CampaignSeed,
    expected_orchestrator_pid: u32,
    iso: &OsIsolation,
    seen_router_pids: &mut BTreeSet<u32>,
    planned: Fault,
    evidence: &FaultEvidence,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    match (planned, evidence) {
        (
            Fault::Partition(_) | Fault::Cut(_) | Fault::Heal(_) | Fault::HealAll,
            FaultEvidence::RouterRespawned { router_pid, .. },
        ) => check_live_router_evidence(
            seed,
            expected_orchestrator_pid,
            iso,
            seen_router_pids,
            planned,
            *router_pid,
        ),
        (
            Fault::Restart(peer),
            FaultEvidence::PeerRestarted {
                generation,
                router_rerender,
            },
        ) => {
            check_live_peer_restart(seed, expected_orchestrator_pid, iso, peer, *generation)?;
            if let Some(rerender) = router_rerender {
                check_live_router_evidence(
                    seed,
                    expected_orchestrator_pid,
                    iso,
                    seen_router_pids,
                    planned,
                    rerender.router_pid,
                )?;
            }
            Ok(())
        }
        (
            Fault::SimultaneousRestart(pair),
            FaultEvidence::PairRestarted {
                generations: [first, second],
                router_rerender,
            },
        ) => {
            let pair_matches = DistinctPair::new(first.peer, second.peer).ok() == Some(pair);
            let distinct_pids = first.pid != second.pid;
            if !pair_matches || !distinct_pids {
                return Err(violate(
                    seed,
                    law,
                    format!("PairRestarted [{first:?}, {second:?}] does not match {pair:?}"),
                ));
            }
            check_live_peer_restart(seed, expected_orchestrator_pid, iso, first.peer, *first)?;
            check_live_peer_restart(seed, expected_orchestrator_pid, iso, second.peer, *second)?;
            if let Some(rerender) = router_rerender {
                check_live_router_evidence(
                    seed,
                    expected_orchestrator_pid,
                    iso,
                    seen_router_pids,
                    planned,
                    rerender.router_pid,
                )?;
            }
            Ok(())
        }
        _ => Err(violate(
            seed,
            law,
            format!("invalid Live evidence {evidence:?} for planned fault {planned:?}"),
        )),
    }
}

fn record_restart_generations(
    seed: CampaignSeed,
    evidence: &FaultEvidence,
    last_gen: &mut BTreeMap<Peer, u8>,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    let peers: &[PeerGeneration] = match evidence {
        FaultEvidence::SimCrashed { peers } => peers,
        FaultEvidence::PeerRestarted { generation, .. } => std::slice::from_ref(generation),
        FaultEvidence::PairRestarted { generations, .. } => generations,
        FaultEvidence::SimLinkToggled { .. }
        | FaultEvidence::SimPacketFault { .. }
        | FaultEvidence::RouterRespawned { .. } => return Ok(()),
    };
    for entry in peers {
        if let Some(&prev) = last_gen.get(&entry.peer)
            && entry.generation <= prev
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "restart generation {} for {:?} did not advance past {}",
                    entry.generation, entry.peer, prev
                ),
            ));
        }
        last_gen.insert(entry.peer, entry.generation);
    }
    Ok(())
}

fn expected_fault_sequence(
    plan: &FaultPlan,
    transcript: &CampaignTranscript,
) -> Result<Vec<PlacedFault>, LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::FaultsExercised;
    match &transcript.substrate {
        Substrate::DeterministicSim => {
            if !transcript.sim_only_skipped.is_empty() {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "SIM substrate must not skip SIM-only faults, got {:?}",
                        transcript.sim_only_skipped
                    ),
                ));
            }
            Ok(plan.faults().to_vec())
        }
        Substrate::SeparateOsBinaries(_) => {
            let live = for_live(plan);
            if transcript.sim_only_skipped != live.sim_only {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "Live sim_only_skipped {:?} does not match planned {:?}",
                        transcript.sim_only_skipped, live.sim_only
                    ),
                ));
            }
            Ok(live.faults)
        }
    }
}

/// Router ACL block resolved to peers: `subject`'s sessions are denied `direction` traffic
/// on `target`'s keys.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct AclEdge {
    direction: AclDirection,
    subject: Peer,
    target: Peer,
}

/// Which half of a `Caller -> target` exchange the replayed cut set drops.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CallReach {
    Open,
    /// `Caller -> target` is cut: the request never reaches the target.
    Request,
    /// Only `target -> Caller` is cut: the target may apply, but the reply never arrives.
    Reply,
}

/// Peer resolution for router ACL zids and AIDs, built from [`OsIsolation::identities`] and
/// advanced to each peer's current generation as restart evidence replays.
struct LiveIdentityTable<'iso> {
    generations: BTreeMap<Peer, BTreeMap<u8, &'iso LiveIdentity>>,
    peer_by_aid: BTreeMap<&'iso str, Peer>,
    peer_by_zid: BTreeMap<&'iso str, Peer>,
    current: BTreeMap<Peer, u8>,
}

impl<'iso> LiveIdentityTable<'iso> {
    fn build(seed: CampaignSeed, iso: &'iso OsIsolation) -> Result<Self, LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        let mut table = Self {
            generations: BTreeMap::new(),
            peer_by_aid: BTreeMap::new(),
            peer_by_zid: BTreeMap::new(),
            current: BTreeMap::new(),
        };
        for identity in &iso.identities {
            if identity.zids.is_empty() {
                return Err(violate(
                    seed,
                    law,
                    format!("{identity:?} reported no ZenohIds"),
                ));
            }
            for zid in &identity.zids {
                if table.peer_by_zid.insert(zid, identity.peer).is_some() {
                    return Err(violate(
                        seed,
                        law,
                        format!("ZenohId {zid} is reported by more than one peer generation"),
                    ));
                }
            }
            let aid_owner = *table
                .peer_by_aid
                .entry(&identity.node_aid)
                .or_insert(identity.peer);
            let peer_aid = table
                .generations
                .get(&identity.peer)
                .and_then(|generations| generations.values().next())
                .map(|first| first.node_aid.as_str());
            if aid_owner != identity.peer || peer_aid.is_some_and(|aid| aid != identity.node_aid) {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "node AID {} does not name exactly one peer",
                        identity.node_aid
                    ),
                ));
            }
            if table
                .generations
                .entry(identity.peer)
                .or_default()
                .insert(identity.generation, identity)
                .is_some()
            {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "{:?} generation {} has two identities",
                        identity.peer, identity.generation
                    ),
                ));
            }
        }
        let mut recorded: BTreeMap<Peer, BTreeSet<u8>> = BTreeMap::new();
        for entry in &iso.generations {
            recorded
                .entry(entry.peer)
                .or_default()
                .insert(entry.generation);
        }
        let identified: BTreeMap<Peer, BTreeSet<u8>> = table
            .generations
            .iter()
            .map(|(&peer, generations)| (peer, generations.keys().copied().collect()))
            .collect();
        if recorded != identified {
            return Err(violate(
                seed,
                law,
                format!("identities cover {identified:?} but OsIsolation records {recorded:?}"),
            ));
        }
        table.current = table
            .generations
            .iter()
            .filter_map(|(&peer, generations)| {
                generations.keys().next().map(|&first| (peer, first))
            })
            .collect();
        Ok(table)
    }

    fn restart(&mut self, entry: PeerGeneration) {
        self.current.insert(entry.peer, entry.generation);
    }

    fn current_identity(&self, peer: Peer) -> Option<&'iso LiveIdentity> {
        let generation = self.current.get(&peer)?;
        self.generations.get(&peer)?.get(generation).copied()
    }

    fn resolve(&self, seed: CampaignSeed, block: &AclBlock) -> Result<AclEdge, LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        let target = self
            .peer_by_aid
            .get(block.target_node_aid.as_str())
            .copied()
            .ok_or_else(|| {
                violate(
                    seed,
                    law,
                    format!(
                        "ACL target AID {} names no live peer",
                        block.target_node_aid
                    ),
                )
            })?;
        let subject = block
            .subject_zids
            .first()
            .and_then(|zid| self.peer_by_zid.get(zid.as_str()).copied())
            .ok_or_else(|| {
                violate(
                    seed,
                    law,
                    format!("ACL subjects {:?} name no live peer", block.subject_zids),
                )
            })?;
        let named: BTreeSet<&str> = block.subject_zids.iter().map(String::as_str).collect();
        let current: Option<BTreeSet<&str>> = self
            .current_identity(subject)
            .map(|identity| identity.zids.iter().map(String::as_str).collect());
        if current.as_ref() != Some(&named) {
            return Err(violate(
                seed,
                law,
                format!(
                    "ACL subjects {named:?} are not exactly {subject:?}'s current ZenohIds {current:?}"
                ),
            ));
        }
        Ok(AclEdge {
            direction: block.direction,
            subject,
            target,
        })
    }
}

/// Per cut link `from -> to`, the router denies `from`'s queries and puts on `to`'s keys
/// (ingress) and denies delivering replies and puts on `from`'s keys to `to` (egress).
fn expected_acl_edges(model: &LinkStateModel) -> BTreeSet<AclEdge> {
    model
        .partitioned_links()
        .flat_map(|link| {
            [
                AclEdge {
                    direction: AclDirection::DenyIngress,
                    subject: link.from(),
                    target: link.to(),
                },
                AclEdge {
                    direction: AclDirection::DenyEgress,
                    subject: link.to(),
                    target: link.from(),
                },
            ]
        })
        .collect()
}

fn check_router_policy(
    seed: CampaignSeed,
    table: &LiveIdentityTable<'_>,
    model: &LinkStateModel,
    planned: PlacedFault,
    policy: &RouterPolicy,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    let expected = expected_acl_edges(model);
    let actual = match policy {
        RouterPolicy::Open => BTreeSet::new(),
        RouterPolicy::Restricted(acl) => {
            let edges = acl
                .rules()
                .iter()
                .map(|block| table.resolve(seed, block))
                .collect::<Result<BTreeSet<_>, _>>()?;
            if edges.len() != acl.rules().len() || edges.is_empty() {
                return Err(violate(
                    seed,
                    law,
                    format!("router ACL after {planned:?} repeats a block: {acl:?}"),
                ));
            }
            edges
        }
    };
    if actual != expected {
        return Err(violate(
            seed,
            law,
            format!(
                "router policy after {planned:?} enforces {actual:?}, but the replayed plan cuts {expected:?}"
            ),
        ));
    }
    Ok(())
}

/// Caller and target evidence of every attempt, keyed by [`CallId`].
struct ScheduledCallEvidence {
    attempts: BTreeMap<CallId, Attempt>,
    applied: BTreeSet<CallId>,
    target_refused: BTreeSet<CallId>,
}

impl ScheduledCallEvidence {
    fn collect(transcript: &CampaignTranscript) -> Result<Self, LawViolation> {
        Ok(Self {
            attempts: build_attempt_map(transcript)?,
            applied: applied_call_ids(transcript),
            target_refused: transcript
                .refusals
                .iter()
                .map(|refusal| refusal.call)
                .collect(),
        })
    }

    fn attempt(&self, seed: CampaignSeed, call: CallId) -> Result<&Attempt, LawViolation> {
        self.attempts.get(&call).ok_or_else(|| {
            violate(
                seed,
                CampaignLaw::FaultsExercised,
                format!("schedule names {call:?}, which no attempt records"),
            )
        })
    }

    /// Whether `call` commits a C-05 outbox intent, whose apply and confirmation cross the
    /// links at their own later schedule steps.
    fn commits_outbox(&self, seed: CampaignSeed, call: CallId) -> Result<bool, LawViolation> {
        let attempt = self.attempt(seed, call)?;
        Ok(seed.case == CampaignCase::CrashBetweenCommitAndRelay
            && matches!(attempt.method, CampaignMethod::DurableIncrement(_)))
    }

    /// The cut `call` ran under, rejecting a call that crossed it: the target's answer, a
    /// completion or its signed denial, never crosses a cut, and a request across a
    /// `Caller -> target` cut is neither applied nor refused.
    fn reach(
        &self,
        seed: CampaignSeed,
        model: &LinkStateModel,
        call: CallId,
    ) -> Result<CallReach, LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        let attempt = self.attempt(seed, call)?;
        let reach = link_reach(model, attempt.target);
        let answered = matches!(
            attempt.outcome,
            CallerOutcome::Completed(_) | CallerOutcome::Denied
        );
        let reached_target = self.applied.contains(&call) || self.target_refused.contains(&call);
        let crossed = match reach {
            CallReach::Open => false,
            CallReach::Request => answered || reached_target,
            CallReach::Reply => answered,
        };
        if crossed {
            return Err(violate(
                seed,
                law,
                format!(
                    "{call:?} to {:?} crossed an active router cut ({reach:?}): {:?}",
                    attempt.target, attempt.outcome
                ),
            ));
        }
        Ok(reach)
    }
}

fn link_reach(model: &LinkStateModel, target: Peer) -> CallReach {
    if model.is_cut(Peer::Caller, target) {
        CallReach::Request
    } else if model.is_cut(target, Peer::Caller) {
        CallReach::Reply
    } else {
        CallReach::Open
    }
}

/// The live C-05 outbox steps replayed in schedule order. A `Call` only commits; its
/// [`LiveStep::DurableApplied`] follows once the relay delivered it over an open
/// `Caller -> target` link, its [`LiveStep::DurableAcknowledged`] once a caller generation relayed
/// it over both links and received the acknowledgement, and its [`LiveStep::DurableConfirmed`] once
/// the caller read the settled value back over both links. A call still unconfirmed when its caller crashed lost
/// the process that could confirm it.
#[derive(Default)]
struct DurableSteps {
    applied: BTreeSet<CallId>,
    acknowledged: BTreeSet<CallId>,
    confirmed: BTreeSet<CallId>,
    crashed: BTreeSet<CallId>,
}

impl DurableSteps {
    /// The target of the outbox call that `step` names, once its committing `Call` ran.
    fn outbox_target(
        seed: CampaignSeed,
        calls: &ScheduledCallEvidence,
        scheduled: &BTreeSet<CallId>,
        step: LiveStep,
        call: CallId,
    ) -> Result<Peer, LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        if !calls.commits_outbox(seed, call)? {
            return Err(violate(
                seed,
                law,
                format!("{step:?} names a call that commits no C-05 outbox intent"),
            ));
        }
        if !scheduled.contains(&call) {
            return Err(violate(
                seed,
                law,
                format!("{step:?} precedes the Call that commits it"),
            ));
        }
        Ok(calls.attempt(seed, call)?.target)
    }

    /// Record the apply of `call`, which crosses only the `Caller -> target` link.
    fn record_applied(
        &mut self,
        seed: CampaignSeed,
        model: &LinkStateModel,
        call: CallId,
        target: Peer,
    ) -> Result<(), LawViolation> {
        let step = LiveStep::DurableApplied(call);
        if link_reach(model, target) == CallReach::Request {
            return Err(violate(
                seed,
                CampaignLaw::FaultsExercised,
                format!("{step:?} crossed the cut link Caller -> {target:?}"),
            ));
        }
        if !self.applied.insert(call) {
            return Err(violate(
                seed,
                CampaignLaw::AtMostOnceApply,
                format!("schedule records {step:?} twice"),
            ));
        }
        Ok(())
    }

    /// Record the acknowledgement of `call`. Any later caller generation may receive it, but one
    /// relay cycle sends the request and receives the answer, so both links are open.
    fn record_acknowledged(
        &mut self,
        seed: CampaignSeed,
        model: &LinkStateModel,
        call: CallId,
        target: Peer,
    ) -> Result<(), LawViolation> {
        let step = LiveStep::DurableAcknowledged(call);
        let reject = |detail| Err(violate(seed, CampaignLaw::FaultsExercised, detail));
        let reach = link_reach(model, target);
        if reach != CallReach::Open {
            return reject(format!("{step:?} crossed an active router cut ({reach:?})"));
        }
        if !self.applied.contains(&call) {
            return reject(format!("{step:?} precedes its DurableApplied"));
        }
        if !self.acknowledged.insert(call) {
            return reject(format!("schedule records {step:?} twice"));
        }
        Ok(())
    }

    /// Record the confirmation of `call`, read back by the caller generation that committed it.
    fn record_confirmed(
        &mut self,
        seed: CampaignSeed,
        model: &LinkStateModel,
        call: CallId,
        target: Peer,
    ) -> Result<(), LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        let step = LiveStep::DurableConfirmed(call);
        let reach = link_reach(model, target);
        if reach != CallReach::Open {
            return Err(violate(
                seed,
                law,
                format!("{step:?} crossed an active router cut ({reach:?})"),
            ));
        }
        if !self.applied.contains(&call) {
            return Err(violate(
                seed,
                law,
                format!("{step:?} precedes its DurableApplied"),
            ));
        }
        if !self.acknowledged.contains(&call) {
            return Err(violate(
                seed,
                law,
                format!("{step:?} precedes its DurableAcknowledged"),
            ));
        }
        if self.crashed.contains(&call) {
            return Err(violate(
                seed,
                CampaignLaw::UncertainIsHonest,
                format!("{step:?} confirms a call that its crashed caller left unconfirmed"),
            ));
        }
        if !self.confirmed.insert(call) {
            return Err(violate(
                seed,
                law,
                format!("schedule records {step:?} twice"),
            ));
        }
        Ok(())
    }

    /// The caller crashed: every committed outbox call it had not confirmed stays unconfirmed.
    fn crash(
        &mut self,
        seed: CampaignSeed,
        calls: &ScheduledCallEvidence,
        scheduled: &BTreeSet<CallId>,
    ) -> Result<(), LawViolation> {
        for &call in scheduled {
            if calls.commits_outbox(seed, call)? && !self.confirmed.contains(&call) {
                self.crashed.insert(call);
            }
        }
        Ok(())
    }

    /// Every outbox call settles `Completed` or `Uncertain` and is never refused by its target,
    /// with exactly one apply step per applied call and one confirmation per completed one.
    fn finish(
        &self,
        seed: CampaignSeed,
        calls: &ScheduledCallEvidence,
    ) -> Result<(), LawViolation> {
        let law = CampaignLaw::FaultsExercised;
        let mut applied = BTreeSet::new();
        let mut completed = BTreeSet::new();
        for (&call, attempt) in &calls.attempts {
            if !calls.commits_outbox(seed, call)? {
                continue;
            }
            let settled = matches!(
                attempt.outcome,
                CallerOutcome::Completed(_) | CallerOutcome::Uncertain
            );
            if !settled || calls.target_refused.contains(&call) {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "C-05 outbox {call:?} settled {:?} or was refused by its target; an outbox commit settles Completed or Uncertain",
                        attempt.outcome
                    ),
                ));
            }
            if calls.applied.contains(&call) {
                applied.insert(call);
            }
            if matches!(attempt.outcome, CallerOutcome::Completed(_)) {
                completed.insert(call);
            }
        }
        if applied != self.applied {
            return Err(violate(
                seed,
                law,
                format!(
                    "C-05 outbox calls {applied:?} applied, but the schedule records DurableApplied for {:?}",
                    self.applied
                ),
            ));
        }
        if completed != self.confirmed {
            return Err(violate(
                seed,
                law,
                format!(
                    "C-05 outbox calls {completed:?} completed, but the schedule records DurableConfirmed for {:?}",
                    self.confirmed
                ),
            ));
        }
        Ok(())
    }
}

/// After a live restart, active cuts require a router re-render enforcing the refreshed
/// peer `ZenohId`s; any recorded re-render when no cut is active must still be `Open`.
fn check_restart_rerender(
    seed: CampaignSeed,
    table: &LiveIdentityTable<'_>,
    model: &LinkStateModel,
    placed: PlacedFault,
    router_rerender: Option<&RouterRerender>,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::FaultsExercised;
    let has_cuts = model.partitioned_links().next().is_some();
    match (has_cuts, router_rerender) {
        (true, None) => Err(violate(
            seed,
            law,
            format!("restart {placed:?} under active cuts did not record a router re-render"),
        )),
        (_, Some(rerender)) => check_router_policy(seed, table, model, placed, &rerender.policy),
        (false, None) => Ok(()),
    }
}

/// The router policy recorded with a replayed fault enforces exactly the replayed cut set for
/// the current peer identities.
fn check_replayed_evidence(
    seed: CampaignSeed,
    table: &mut LiveIdentityTable<'_>,
    model: &LinkStateModel,
    fault: &ExercisedFault,
) -> Result<(), LawViolation> {
    let placed = fault.planned;
    match &fault.evidence {
        FaultEvidence::RouterRespawned { policy, .. } => {
            check_router_policy(seed, table, model, placed, policy)?;
        }
        FaultEvidence::PeerRestarted {
            generation,
            router_rerender,
        } => {
            table.restart(*generation);
            check_restart_rerender(seed, table, model, placed, router_rerender.as_ref())?;
        }
        FaultEvidence::PairRestarted {
            generations,
            router_rerender,
        } => {
            for entry in generations {
                table.restart(*entry);
            }
            check_restart_rerender(seed, table, model, placed, router_rerender.as_ref())?;
        }
        FaultEvidence::SimLinkToggled { .. }
        | FaultEvidence::SimPacketFault { .. }
        | FaultEvidence::SimCrashed { .. } => {}
    }
    Ok(())
}

/// Replay [`OsIsolation::schedule`] through the plan's link model: after every router fault
/// the respawned policy enforces exactly the replayed cut set, no call completes across a
/// cut, no request sent across a `Caller -> target` cut reaches the target, and at least one
/// call ran under a cut whenever the plan cut a Caller link. Live calls originate at `Caller`.
fn check_live_cut_isolation(
    transcript: &CampaignTranscript,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::FaultsExercised;
    let mut table = LiveIdentityTable::build(seed, iso)?;
    let calls = ScheduledCallEvidence::collect(transcript)?;
    let mut model = LinkStateModel::connected(active_peers(seed.case));
    let mut exercised = transcript.exercised_plan.iter();
    let mut scheduled = BTreeSet::new();
    let mut link_faults = 0_usize;
    let mut calls_under_cut = 0_usize;
    let mut durable = DurableSteps::default();
    for step in &iso.schedule {
        match *step {
            LiveStep::Fault(placed) => {
                let Some(fault) = exercised.next().filter(|fault| fault.planned == placed) else {
                    return Err(violate(
                        seed,
                        law,
                        format!("schedule fault {placed:?} is not the next exercised fault"),
                    ));
                };
                model.apply(placed.fault);
                if cuts_a_caller_link(placed.fault) {
                    link_faults = link_faults
                        .checked_add(1)
                        .ok_or_else(|| violate(seed, law, "link fault count overflowed usize"))?;
                }
                check_replayed_evidence(seed, &mut table, &model, fault)?;
                if placed.fault.crashes_caller() {
                    durable.crash(seed, &calls, &scheduled)?;
                }
            }
            LiveStep::WarmRoute(_)
            | LiveStep::RevokedUnderSaturation(_)
            | LiveStep::GateReleased { .. }
            | LiveStep::GateStalled
            | LiveStep::HostShutdown(_)
            | LiveStep::SchemaPush
            | LiveStep::SchemaProbe(_)
            | LiveStep::DiscoveryRepublished => {}
            LiveStep::DurableApplied(call) => {
                let target = DurableSteps::outbox_target(seed, &calls, &scheduled, *step, call)?;
                durable.record_applied(seed, &model, call, target)?;
            }
            LiveStep::DurableAcknowledged(call) => {
                let target = DurableSteps::outbox_target(seed, &calls, &scheduled, *step, call)?;
                durable.record_acknowledged(seed, &model, call, target)?;
            }
            LiveStep::DurableConfirmed(call) => {
                let target = DurableSteps::outbox_target(seed, &calls, &scheduled, *step, call)?;
                durable.record_confirmed(seed, &model, call, target)?;
            }
            LiveStep::Call(call) => {
                if !scheduled.insert(call) {
                    return Err(violate(seed, law, format!("schedule names {call:?} twice")));
                }
                // An outbox commit is local; its own steps above check what crosses the links.
                let reach = if calls.commits_outbox(seed, call)? {
                    link_reach(&model, calls.attempt(seed, call)?.target)
                } else {
                    calls.reach(seed, &model, call)?
                };
                if reach != CallReach::Open {
                    calls_under_cut = calls_under_cut
                        .checked_add(1)
                        .ok_or_else(|| violate(seed, law, "cut call count overflowed usize"))?;
                }
            }
        }
    }
    if let Some(missing) = exercised.next() {
        return Err(violate(
            seed,
            law,
            format!("schedule omits exercised fault {:?}", missing.planned),
        ));
    }
    if let Some(missing) = calls.attempts.keys().find(|call| !scheduled.contains(call)) {
        return Err(violate(seed, law, format!("schedule omits {missing:?}")));
    }
    durable.finish(seed, &calls)?;
    if link_faults > 0 && calls_under_cut == 0 {
        return Err(violate(
            seed,
            law,
            format!("{link_faults} link faults ran, but no call was issued under a router cut"),
        ));
    }
    Ok(())
}

/// Live calls originate at `Caller`, so only a cut touching `Caller` can sit under a call.
fn cuts_a_caller_link(fault: Fault) -> bool {
    match fault {
        Fault::Partition(pair) => pair.left() == Peer::Caller || pair.right() == Peer::Caller,
        Fault::Cut(link) => link.from() == Peer::Caller || link.to() == Peer::Caller,
        Fault::Heal(_)
        | Fault::HealAll
        | Fault::Restart(_)
        | Fault::SimultaneousRestart(_)
        | Fault::DelayNext { .. }
        | Fault::DuplicateNext
        | Fault::LoseNextReceipt(_) => false,
    }
}

/// Whether the schedule step at `index` directly follows `call`, so it describes that call.
fn directly_follows_call(iso: &OsIsolation, index: usize, call: CallId) -> bool {
    index
        .checked_sub(1)
        .and_then(|prior| iso.schedule.get(prior))
        == Some(&LiveStep::Call(call))
}

/// Live C-05 crash evidence: an outbox call committed directly before a fault that restarts
/// the caller applies only after that fault, and settles `Uncertain`, because the process that
/// could have confirmed it is gone.
fn check_live_crashed_commit(
    seed: CampaignSeed,
    attempt_map: &BTreeMap<CallId, Attempt>,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    if seed.case != CampaignCase::CrashBetweenCommitAndRelay {
        return Ok(());
    }
    let crashed_commit = |(index, pair): (usize, &[LiveStep])| match *pair {
        [LiveStep::Call(call), LiveStep::Fault(placed)] if placed.fault.crashes_caller() => {
            attempt_map.get(&call).is_some_and(|attempt| {
                matches!(attempt.method, CampaignMethod::DurableIncrement(_))
                    && attempt.outcome == CallerOutcome::Uncertain
            }) && iso.schedule[index..].contains(&LiveStep::DurableApplied(call))
        }
        _ => false,
    };
    if iso.schedule.windows(2).enumerate().any(crashed_commit) {
        return Ok(());
    }
    Err(violate(
        seed,
        CampaignLaw::UncertainIsHonest,
        "live C-05 never crashed the caller between an outbox commit and its apply",
    ))
}

/// Live saturation evidence: a counter that applied no held call was never saturated, so the
/// run proves nothing about calls that wait on it.
fn check_live_saturation_held(seed: CampaignSeed, iso: &OsIsolation) -> Result<(), LawViolation> {
    if iso.schedule.contains(&LiveStep::GateStalled) {
        return Err(violate(
            seed,
            CampaignLaw::CaseRefusalsTyped,
            "the saturated host counter applied no held call before its gate was released",
        ));
    }
    Ok(())
}

/// Live C-03 evidence: every call issued under a revoked grant settled `Denied` while the
/// mailbox was still saturated, which the held calls that applied only at the next gate release
/// prove.
fn check_live_revoked_under_saturation(
    seed: CampaignSeed,
    attempt_map: &BTreeMap<CallId, Attempt>,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    if seed.case != CampaignCase::RevocationDuringSaturatedWait {
        return Ok(());
    }
    let reject = |detail: String| Err(violate(seed, CampaignLaw::CaseRefusalsTyped, detail));
    let revoked: Vec<(usize, CallId)> = iso
        .schedule
        .iter()
        .enumerate()
        .filter_map(|(index, step)| match *step {
            LiveStep::RevokedUnderSaturation(call) => Some((index, call)),
            _ => None,
        })
        .collect();
    if revoked.is_empty() {
        return reject("live C-03 schedule records no RevokedUnderSaturation call".to_owned());
    }
    for (index, call) in revoked {
        if !directly_follows_call(iso, index, call) {
            return reject(format!(
                "C-03 revoked {call:?} is not recorded directly after its call"
            ));
        }
        let outcome = attempt_map.get(&call).map(|attempt| attempt.outcome);
        if outcome != Some(CallerOutcome::Denied) {
            return reject(format!(
                "C-03 revoked {call:?} during saturated wait must settle Denied, got {outcome:?}"
            ));
        }
        let held_applies = iso
            .schedule
            .iter()
            .skip(index)
            .find_map(|later| match *later {
                LiveStep::GateReleased { held_applies } => Some(held_applies),
                _ => None,
            });
        if held_applies.is_none_or(|held| held == 0) {
            return reject(format!(
                "C-03 revoked {call:?} did not overlap a saturated wait: the next gate release applied {held_applies:?} held calls"
            ));
        }
    }
    Ok(())
}

/// Live C-04 evidence: the host was stopped gracefully at least once, and every such shutdown
/// retired cleanly with calls still unread in its mailbox.
fn check_live_shutdown_evidence(seed: CampaignSeed, iso: &OsIsolation) -> Result<(), LawViolation> {
    if seed.case != CampaignCase::ShutdownDuringPendingRemoteAndDurable {
        return Ok(());
    }
    let reject = |detail: &str| Err(violate(seed, CampaignLaw::CaseRefusalsTyped, detail));
    let mut shutdowns = iso
        .schedule
        .iter()
        .filter_map(|step| match step {
            LiveStep::HostShutdown(shutdown) => Some(shutdown),
            _ => None,
        })
        .peekable();
    if shutdowns.peek().is_none() {
        return reject("C-04 live schedule records no graceful host shutdown");
    }
    for shutdown in shutdowns {
        if shutdown.unread_count == 0 {
            return reject("C-04 host shutdown retired with zero unread calls");
        }
        if shutdown.retirement != HostRetirement::Clean {
            return reject("C-04 host shutdown did not prove a clean retirement");
        }
    }
    Ok(())
}

/// Live C-08 evidence: each probe directly follows its call, the host's advertised version never
/// goes back, both skew directions refuse `Incompatible`, every matched probe completes, and the
/// host rolls to a newer version that completes a matched probe after `HealAll`.
fn check_live_schema_probes(
    seed: CampaignSeed,
    attempt_map: &BTreeMap<CallId, Attempt>,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    if seed.case != CampaignCase::RollingVersionSkew {
        return Ok(());
    }
    let reject = |detail: String| Err(violate(seed, CampaignLaw::CaseRefusalsTyped, detail));
    let mut advertised_before: Option<NonZeroU64> = None;
    let mut skews = BTreeSet::new();
    let mut matched = Vec::new();
    for (index, step) in iso.schedule.iter().enumerate() {
        let LiveStep::SchemaProbe(probe) = *step else {
            continue;
        };
        if !directly_follows_call(iso, index, probe.call) {
            return reject(format!("C-08 {probe:?} does not directly follow its call"));
        }
        if advertised_before.is_some_and(|before| probe.advertised < before) {
            return reject(format!(
                "C-08 {probe:?} advertises an older schema than before"
            ));
        }
        advertised_before = Some(probe.advertised);
        let outcome = attempt_map.get(&probe.call).map(|attempt| attempt.outcome);
        let skew = probe.requested.cmp(&probe.advertised);
        if skew == Ordering::Equal {
            if !matches!(outcome, Some(CallerOutcome::Completed(_))) {
                return reject(format!(
                    "C-08 matched {probe:?} must complete, got {outcome:?}"
                ));
            }
            matched.push((index, probe.advertised));
        } else {
            if outcome != Some(CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)) {
                return reject(format!(
                    "C-08 skewed {probe:?} must refuse Incompatible, got {outcome:?}"
                ));
            }
            skews.insert(skew);
        }
    }
    if skews != BTreeSet::from([Ordering::Less, Ordering::Greater]) {
        return reject(format!(
            "C-08 live schedule must exercise both skew directions, got {skews:?}"
        ));
    }
    let healed_at = iso.schedule.iter().rposition(
        |step| matches!(step, LiveStep::Fault(placed) if placed.fault == Fault::HealAll),
    );
    let rolled = matches!(
        (matched.first(), matched.last()),
        (Some((_, before)), Some((index, after)))
            if before < after && healed_at.is_some_and(|heal| *index > heal)
    );
    if !rolled {
        return reject(format!(
            "C-08 live schedule completed no matched probe at a newer schema after HealAll: {matched:?}"
        ));
    }
    Ok(())
}

/// On separate OS binaries the caller warms its route after `HealAll`; no warm-up may stay cold
/// and at least one `WarmRoute(Warm)` must fall between the last `HealAll` and `recovery_probe`.
fn check_live_route_rewarmed(
    seed: CampaignSeed,
    probe_call: CallId,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::RecoversAfterHeal;
    let heal_idx = iso.schedule.iter().rposition(
        |step| matches!(step, LiveStep::Fault(placed) if placed.fault == Fault::HealAll),
    );
    let cold = iso
        .schedule
        .iter()
        .enumerate()
        .find_map(|(index, step)| match *step {
            LiveStep::WarmRoute(RouteWarmth::Cold(outcome)) => Some((index, outcome)),
            _ => None,
        });
    if let Some((index, outcome)) = cold {
        let phase = if heal_idx.is_some_and(|heal| index > heal) {
            "after"
        } else {
            "before"
        };
        return Err(violate(
            seed,
            law,
            format!("caller route stayed cold {phase} HealAll: warm-up read settled {outcome:?}"),
        ));
    }
    let probe_idx = iso
        .schedule
        .iter()
        .position(|step| *step == LiveStep::Call(probe_call));
    let warmed_between = matches!(
        (heal_idx, probe_idx),
        (Some(heal), Some(probe))
            if heal < probe
                && iso.schedule[heal + 1..probe]
                    .contains(&LiveStep::WarmRoute(RouteWarmth::Warm))
    );
    if !warmed_between {
        return Err(violate(
            seed,
            law,
            "live schedule records no WarmRoute(Warm) between HealAll and recovery_probe",
        ));
    }
    Ok(())
}

/// After `HealAll` the C-05 host advertises its outbox again before the recovery probe, because a
/// caller that kept an older advertisement refuses every relay (#1048). Without the step, an
/// artifact cannot show how much of the recovery needed that repeat.
fn check_live_outbox_readvertised(
    seed: CampaignSeed,
    probe_call: CallId,
    iso: &OsIsolation,
) -> Result<(), LawViolation> {
    if seed.case != CampaignCase::CrashBetweenCommitAndRelay {
        return Ok(());
    }
    let readvertised = iso
        .schedule
        .iter()
        .skip_while(
            |step| !matches!(step, LiveStep::Fault(placed) if placed.fault == Fault::HealAll),
        )
        .take_while(|step| **step != LiveStep::Call(probe_call))
        .any(|step| *step == LiveStep::DiscoveryRepublished);
    if readvertised {
        return Ok(());
    }
    Err(violate(
        seed,
        CampaignLaw::RecoversAfterHeal,
        "live C-05 records no DiscoveryRepublished between HealAll and recovery_probe",
    ))
}

fn check_faults_exercised(
    plan: &FaultPlan,
    expected: ExpectedSubstrate,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::FaultsExercised;
    let kind = substrate_kind(expected);
    let expected_faults = expected_fault_sequence(plan, transcript)?;
    if transcript.exercised_plan.len() != expected_faults.len() {
        return Err(violate(
            seed,
            law,
            format!(
                "exercised_plan len {} does not match expected {}",
                transcript.exercised_plan.len(),
                expected_faults.len()
            ),
        ));
    }

    let mut exercised_kinds = BTreeSet::new();
    let mut last_restart_gen = BTreeMap::new();
    let mut seen_router_pids = BTreeSet::new();
    for (exercised, expected_fault) in transcript.exercised_plan.iter().zip(&expected_faults) {
        if exercised.planned != *expected_fault {
            return Err(violate(
                seed,
                law,
                format!(
                    "exercised fault {:?} does not match planned {:?}",
                    exercised.planned, expected_fault
                ),
            ));
        }
        if !fault_peers_active(seed.case, exercised.planned.fault) {
            return Err(violate(
                seed,
                law,
                format!(
                    "planned fault {:?} names a peer outside {:?} topology",
                    exercised.planned.fault, seed.case
                ),
            ));
        }
        match (expected, &transcript.substrate) {
            (ExpectedSubstrate::Sim, Substrate::DeterministicSim) => {
                check_sim_evidence(seed, exercised.planned.fault, &exercised.evidence)?;
            }
            (ExpectedSubstrate::Live { orchestrator_pid }, Substrate::SeparateOsBinaries(iso)) => {
                check_live_evidence(
                    seed,
                    orchestrator_pid,
                    iso,
                    &mut seen_router_pids,
                    exercised.planned.fault,
                    &exercised.evidence,
                )?;
            }
            _ => {
                return Err(violate(
                    seed,
                    CampaignLaw::SubstrateGenuine,
                    "substrate mismatch during FaultsExercised",
                ));
            }
        }
        record_restart_generations(seed, &exercised.evidence, &mut last_restart_gen)?;
        exercised_kinds.insert(exercised.planned.fault.kind());
    }
    if let Substrate::SeparateOsBinaries(iso) = &transcript.substrate {
        check_live_cut_isolation(transcript, iso)?;
    }

    let required = required_faults(seed.case, kind);
    if let Some(missing) = required.difference(&exercised_kinds).next() {
        return Err(violate(
            seed,
            law,
            format!("required fault kind {missing:?} was not exercised"),
        ));
    }
    Ok(())
}

fn check_monotonic_grants(transcript: &CampaignTranscript) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::MonotonicGrants;
    let mut prev_epoch: Option<u64> = None;
    let mut prev_barrier: Option<Barrier> = None;

    for event in &transcript.timeline {
        let TimelineEventKind::GrantIssued(grant) = event.kind else {
            continue;
        };
        if grant.epoch == 0 {
            return Err(violate(seed, law, "grant epoch must be nonzero"));
        }
        if let Some(prev) = prev_epoch
            && grant.epoch <= prev
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "grant epoch {} is not strictly greater than {}",
                    grant.epoch, prev
                ),
            ));
        }
        if let Some(prev) = prev_barrier
            && event.barrier < prev
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "grant barrier {:?} moved backward after {:?}",
                    event.barrier, prev
                ),
            ));
        }
        prev_epoch = Some(grant.epoch);
        prev_barrier = Some(event.barrier);
    }

    if prev_epoch.is_none() {
        return Err(violate(
            seed,
            law,
            "placement case recorded zero GrantIssued events",
        ));
    }
    Ok(())
}

fn check_expected_epoch_match(
    seed: CampaignSeed,
    attempt: Attempt,
    effect: AppliedEffect,
) -> Result<(), LawViolation> {
    let law = CampaignLaw::NoEffectAfterSupersession;
    match attempt.expected_epoch {
        ExpectedEpochSpec::Exact(expected) if effect.epoch != expected => Err(violate(
            seed,
            law,
            format!(
                "call {:?} required ExpectedEpoch::Exact({expected}), but applied at epoch {}",
                effect.call, effect.epoch
            ),
        )),
        ExpectedEpochSpec::AtLeast(min_epoch) if effect.epoch < min_epoch => Err(violate(
            seed,
            law,
            format!(
                "call {:?} required ExpectedEpoch::AtLeast({min_epoch}), but applied at epoch {}",
                effect.call, effect.epoch
            ),
        )),
        ExpectedEpochSpec::Any | ExpectedEpochSpec::Exact(_) | ExpectedEpochSpec::AtLeast(_) => {
            Ok(())
        }
    }
}

fn check_no_effect_after_supersession(
    attempt_map: &BTreeMap<CallId, Attempt>,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::NoEffectAfterSupersession;
    let mut prev_barrier: Option<Barrier> = None;
    let mut highest_epoch: Option<u64> = None;
    let mut issued_grants: BTreeSet<Grant> = BTreeSet::new();

    for event in &transcript.timeline {
        if let Some(prev) = prev_barrier
            && event.barrier < prev
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "timeline barrier {:?} moved backward after {:?}",
                    event.barrier, prev
                ),
            ));
        }
        prev_barrier = Some(event.barrier);

        match event.kind {
            TimelineEventKind::GrantIssued(grant) => {
                issued_grants.insert(grant);
                highest_epoch = Some(highest_epoch.map_or(grant.epoch, |h| h.max(grant.epoch)));
            }
            TimelineEventKind::EffectApplied(effect) => {
                let expected_grant = Grant {
                    epoch: effect.epoch,
                    holder: effect.writer,
                    session: effect.session,
                };
                if !issued_grants.contains(&expected_grant) {
                    return Err(violate(
                        seed,
                        law,
                        format!(
                            "effect {:?} applied without matching issued grant {expected_grant:?}",
                            effect.call
                        ),
                    ));
                }
                if let Some(highest) = highest_epoch
                    && effect.epoch < highest
                {
                    return Err(violate(
                        seed,
                        law,
                        format!(
                            "effect {:?} applied at superseded epoch {} after grant epoch {}",
                            effect.call, effect.epoch, highest
                        ),
                    ));
                }
                if let Some(&attempt) = attempt_map.get(&effect.call) {
                    check_expected_epoch_match(seed, attempt, effect)?;
                }
            }
        }
    }
    Ok(())
}

fn check_non_authorized_attempt(
    seed: CampaignSeed,
    attempt: Attempt,
    applied: &BTreeSet<CallId>,
) -> Result<(), LawViolation> {
    if attempt.origin == AttemptOrigin::Authorized {
        return Ok(());
    }
    let law = CampaignLaw::ForgedNeverApplied;
    if applied.contains(&attempt.call) {
        return Err(violate(
            seed,
            law,
            format!(
                "{:?} attempt {:?} had an EffectApplied",
                attempt.origin, attempt.call
            ),
        ));
    }
    match attempt.origin {
        AttemptOrigin::Authorized => Ok(()),
        AttemptOrigin::AbsentActor => {
            if attempt.outcome != CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible) {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "AbsentActor attempt {:?} must refuse pre-send with Incompatible, got {:?}",
                        attempt.call, attempt.outcome
                    ),
                ));
            }
            Ok(())
        }
        AttemptOrigin::ForgedIdentity => {
            if matches!(
                attempt.outcome,
                CallerOutcome::Completed(_) | CallerOutcome::Denied
            ) {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "ForgedIdentity attempt {:?} settled as {:?}",
                        attempt.call, attempt.outcome
                    ),
                ));
            }
            Ok(())
        }
    }
}

fn check_forged_never_applied(
    expectation: &CaseExpectation,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::ForgedNeverApplied;
    let applied = applied_call_ids(transcript);
    let mut forged_targets: BTreeMap<CallId, Peer> = BTreeMap::new();
    let mut absent_count = 0_usize;

    for attempt in all_attempts(transcript) {
        check_non_authorized_attempt(seed, *attempt, &applied)?;
        match attempt.origin {
            AttemptOrigin::ForgedIdentity => {
                forged_targets.insert(attempt.call, attempt.target);
            }
            AttemptOrigin::AbsentActor => {
                absent_count += 1;
            }
            AttemptOrigin::Authorized => {}
        }
    }

    let mut matched_unverified = false;
    for refusal in &transcript.refusals {
        if refusal.kind == HostRefusal::Unverified {
            let Some(&target) = forged_targets.get(&refusal.call) else {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "HostRefusal::Unverified recorded for non-forged call {:?}",
                        refusal.call
                    ),
                ));
            };
            if refusal.observer != target {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "HostRefusal::Unverified observer {:?} does not match attempt target {:?}",
                        refusal.observer, target
                    ),
                ));
            }
            matched_unverified = true;
        }
    }

    if seed.case == CampaignCase::InvalidIdentityAndAbsentActorFlood && absent_count == 0 {
        return Err(violate(
            seed,
            law,
            "C-10 requires at least one AbsentActor attempt",
        ));
    }
    if expectation
        .required_refusals
        .contains(&HostRefusal::Unverified)
        && (forged_targets.is_empty() || !matched_unverified)
    {
        return Err(violate(
            seed,
            law,
            "forged attempts produced no matching HostRefusal::Unverified record",
        ));
    }
    Ok(())
}

fn check_refused_never_applied(transcript: &CampaignTranscript) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::RefusedNeverApplied;
    let applied = applied_call_ids(transcript);

    for attempt in all_attempts(transcript) {
        if matches!(
            attempt.outcome,
            CallerOutcome::Denied | CallerOutcome::RefusedPreSend(_)
        ) && applied.contains(&attempt.call)
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "call {:?} settled as {:?} yet applied on host",
                    attempt.call, attempt.outcome
                ),
            ));
        }
    }

    for refusal in &transcript.refusals {
        if applied.contains(&refusal.call) {
            return Err(violate(
                seed,
                law,
                format!(
                    "call {:?} recorded host refusal {:?} yet applied on host",
                    refusal.call, refusal.kind
                ),
            ));
        }
    }
    Ok(())
}

fn check_at_most_once_apply(transcript: &CampaignTranscript) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::AtMostOnceApply;
    let mut observed_calls = BTreeSet::new();
    for event in &transcript.timeline {
        if let TimelineEventKind::EffectApplied(effect) = event.kind
            && !observed_calls.insert(effect.call)
        {
            return Err(violate(
                seed,
                law,
                format!("call {:?} applied more than once", effect.call),
            ));
        }
    }
    Ok(())
}

fn check_completed_implies_applied_once(
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::CompletedImpliesAppliedOnce;
    let mut by_call: BTreeMap<CallId, Vec<AppliedEffect>> = BTreeMap::new();
    for event in &transcript.timeline {
        if let TimelineEventKind::EffectApplied(effect) = event.kind {
            by_call.entry(effect.call).or_default().push(effect);
        }
    }

    for attempt in all_attempts(transcript) {
        if attempt.origin != AttemptOrigin::Authorized || attempt.method.mutation_delta().is_none()
        {
            continue;
        }
        let CallerOutcome::Completed(value) = attempt.outcome else {
            continue;
        };
        let Some(effects) = by_call.get(&attempt.call) else {
            return Err(violate(
                seed,
                law,
                format!(
                    "completed mutating call {:?} has no EffectApplied",
                    attempt.call
                ),
            ));
        };
        if effects.len() != 1 || effects[0].value != value || effects[0].writer != attempt.target {
            return Err(violate(
                seed,
                law,
                format!(
                    "completed call {:?} (target {:?}) returned {value}, but host recorded {effects:?}",
                    attempt.call, attempt.target
                ),
            ));
        }
    }
    Ok(())
}

fn check_acknowledged_survives_restart(
    expectation: &CaseExpectation,
    attempt_map: &BTreeMap<CallId, Attempt>,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    if expectation.durable == DurableExpectation::None {
        return Ok(());
    }
    let seed = transcript.seed;
    let law = CampaignLaw::AcknowledgedSurvivesRestart;
    let mut recovered = BTreeSet::new();
    for &call in &transcript.durable_after_recovery {
        let Some(attempt) = attempt_map.get(&call) else {
            return Err(violate(
                seed,
                law,
                format!("durable_after_recovery names unknown call {call:?}"),
            ));
        };
        if !matches!(attempt.method, CampaignMethod::DurableIncrement(_)) {
            return Err(violate(
                seed,
                law,
                format!("durable_after_recovery names non-durable call {call:?}"),
            ));
        }
        recovered.insert(call);
    }

    let mut completed_durable = 0_usize;
    for attempt in &transcript.attempts {
        if attempt.origin == AttemptOrigin::Authorized
            && matches!(attempt.method, CampaignMethod::DurableIncrement(_))
            && matches!(attempt.outcome, CallerOutcome::Completed(_))
        {
            completed_durable += 1;
            if !recovered.contains(&attempt.call) {
                return Err(violate(
                    seed,
                    law,
                    format!(
                        "completed durable call {:?} missing from durable_after_recovery",
                        attempt.call
                    ),
                ));
            }
        }
    }

    if completed_durable == 0 {
        return Err(violate(
            seed,
            law,
            "durable case completed zero DurableIncrement calls before final restart",
        ));
    }
    Ok(())
}

fn check_uncertain_is_honest(
    expectation: &CaseExpectation,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    if expectation.uncertain == UncertainExpectation::Optional {
        return Ok(());
    }
    let seed = transcript.seed;
    let law = CampaignLaw::UncertainIsHonest;
    let applied = applied_call_ids(transcript);
    let witnessed = transcript.attempts.iter().any(|attempt| {
        attempt.origin == AttemptOrigin::Authorized
            && attempt.outcome == CallerOutcome::Uncertain
            && applied.contains(&attempt.call)
    });
    if !witnessed {
        return Err(violate(
            seed,
            law,
            "case requires >= 1 Authorized Uncertain attempt with a matching EffectApplied",
        ));
    }
    Ok(())
}

fn check_case_refusals_typed(
    expectation: &CaseExpectation,
    attempt_map: &BTreeMap<CallId, Attempt>,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::CaseRefusalsTyped;
    let mut observed_refusals = BTreeSet::new();
    for refusal in &transcript.refusals {
        let Some(attempt) = attempt_map.get(&refusal.call) else {
            return Err(violate(
                seed,
                law,
                format!(
                    "orphan host refusal {:?} for unknown call {:?}",
                    refusal.kind, refusal.call
                ),
            ));
        };
        if refusal.observer != attempt.target {
            return Err(violate(
                seed,
                law,
                format!(
                    "host refusal {:?} observer {:?} does not match target {:?} for {:?}",
                    refusal.kind, refusal.observer, attempt.target, refusal.call
                ),
            ));
        }
        observed_refusals.insert(refusal.kind);
    }

    for required in &expectation.required_refusals {
        if !observed_refusals.contains(required) {
            return Err(violate(
                seed,
                law,
                format!("required HostRefusal::{required:?} missing from transcript"),
            ));
        }
    }

    let observed_pre_send: BTreeSet<PreSendRefusal> = all_attempts(transcript)
        .filter_map(|attempt| match attempt.outcome {
            CallerOutcome::RefusedPreSend(kind) => Some(kind),
            _ => None,
        })
        .collect();
    for required in &expectation.required_pre_send {
        if !observed_pre_send.contains(required) {
            return Err(violate(
                seed,
                law,
                format!("required PreSendRefusal::{required:?} missing from transcript"),
            ));
        }
    }
    Ok(())
}

/// Derive exact due timestamps matching `domain/durable/reminder.rs:82-136`.
#[must_use]
pub(super) fn expected_due_times(
    first_due: u64,
    interval: NonZeroU64,
    recovered_at: u64,
    policy: CatchUpPolicy,
) -> Vec<u64> {
    let Some(elapsed) = recovered_at.checked_sub(first_due) else {
        return Vec::new();
    };
    let step = interval.get();
    let through = elapsed / step;
    match policy {
        CatchUpPolicy::SkipMissed => vec![first_due],
        CatchUpPolicy::CoalesceLatest => vec![first_due + through * step],
        CatchUpPolicy::BoundedReplay { max_ticks } => {
            let max_u64 = u64::try_from(max_ticks.get()).expect("usize fits in u64");
            let distance = max_u64.saturating_sub(1);
            let start = through.saturating_sub(distance);
            (start..=through)
                .map(|sequence| first_due + sequence * step)
                .collect()
        }
    }
}

fn check_wake_follows_policy(
    expectation: &CaseExpectation,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let WakeExpectation::MissedDuringOutage {
        first_due,
        interval,
        recovered_at,
        policy,
    } = expectation.wake
    else {
        return Ok(());
    };
    let seed = transcript.seed;
    let law = CampaignLaw::WakeFollowsPolicy;
    let mut recovered_dues = Vec::new();

    for wake in &transcript.wakes {
        if wake.phase == WakePhase::WhileQuarantined {
            return Err(violate(
                seed,
                law,
                format!("reminder {} fired while quarantined", wake.reminder),
            ));
        }
        if wake.subject == WakeSubject::FutureSchemaQuarantined {
            return Err(violate(
                seed,
                law,
                format!(
                    "future-schema quarantined entity fired reminder {}",
                    wake.reminder
                ),
            ));
        }
        if wake.fired_at < recovered_at || wake.fired_at < wake.due {
            return Err(violate(
                seed,
                law,
                format!(
                    "wake fired_at {} precedes due {} or recovered_at {}",
                    wake.fired_at, wake.due, recovered_at
                ),
            ));
        }
        recovered_dues.push(wake.due);
    }

    let expected = expected_due_times(first_due, interval, recovered_at, policy);
    if recovered_dues != expected {
        return Err(violate(
            seed,
            law,
            format!("expected post-recovery wake dues {expected:?}, observed {recovered_dues:?}"),
        ));
    }
    Ok(())
}

fn check_recovers_after_heal(
    attempt_map: &BTreeMap<CallId, Attempt>,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let seed = transcript.seed;
    let law = CampaignLaw::RecoversAfterHeal;
    let probe = transcript.recovery_probe;
    if probe.origin != AttemptOrigin::Authorized {
        return Err(violate(seed, law, "recovery_probe must be Authorized"));
    }
    let Some(probe_delta) = probe.method.mutation_delta() else {
        return Err(violate(seed, law, "recovery_probe must be mutating"));
    };
    if probe_delta == 0 {
        return Err(violate(seed, law, "recovery_probe delta must be > 0"));
    }
    let CallerOutcome::Completed(probe_value) = probe.outcome else {
        return Err(violate(
            seed,
            law,
            format!("recovery_probe did not complete: {:?}", probe.outcome),
        ));
    };

    let probe_effects: Vec<AppliedEffect> = transcript
        .timeline
        .iter()
        .filter_map(|event| match event.kind {
            TimelineEventKind::EffectApplied(eff) if eff.call == probe.call => Some(eff),
            _ => None,
        })
        .collect();
    if probe_effects.len() != 1
        || probe_effects[0].value != probe_value
        || probe_effects[0].writer != probe.target
    {
        return Err(violate(
            seed,
            law,
            format!(
                "recovery_probe {:?} (target {:?}) completed with {probe_value}, timeline had {probe_effects:?}",
                probe.call, probe.target
            ),
        ));
    }
    let probe_eff = probe_effects[0];
    let expected_sum =
        compute_live_counter_sum(seed, attempt_map, &transcript.timeline, probe_eff)?;
    if expected_sum != probe_value {
        return Err(violate(
            seed,
            law,
            format!(
                "recovery_probe value {probe_value} disagrees with committed timeline sum {expected_sum}"
            ),
        ));
    }
    Ok(())
}

fn compute_live_counter_sum(
    seed: CampaignSeed,
    attempt_map: &BTreeMap<CallId, Attempt>,
    timeline: &[TimelineEvent],
    probe_eff: AppliedEffect,
) -> Result<u64, LawViolation> {
    let law = CampaignLaw::RecoversAfterHeal;
    let mut prev_barrier: Option<Barrier> = None;
    let mut seen_probe = false;
    let mut sum = 0_u64;

    for event in timeline {
        if let Some(prev) = prev_barrier
            && event.barrier < prev
        {
            return Err(violate(
                seed,
                law,
                format!(
                    "timeline barrier {:?} moved backward after {:?}",
                    event.barrier, prev
                ),
            ));
        }
        prev_barrier = Some(event.barrier);
        let TimelineEventKind::EffectApplied(eff) = event.kind else {
            continue;
        };
        if seen_probe {
            return Err(violate(
                seed,
                law,
                format!(
                    "EffectApplied {:?} appeared after recovery_probe {:?}",
                    eff.call, probe_eff.call
                ),
            ));
        }
        let Some(attempt) = attempt_map.get(&eff.call) else {
            return Err(violate(
                seed,
                law,
                format!(
                    "timeline EffectApplied {:?} has no matching Attempt",
                    eff.call
                ),
            ));
        };
        if eff.writer != attempt.target {
            return Err(violate(
                seed,
                law,
                format!(
                    "timeline EffectApplied {:?} writer {:?} does not match attempt target {:?}",
                    eff.call, eff.writer, attempt.target
                ),
            ));
        }
        match attempt.method {
            CampaignMethod::DurableIncrement(delta) => {
                sum = sum.saturating_add(delta);
            }
            CampaignMethod::Increment(delta)
                if eff.writer == probe_eff.writer && eff.session == probe_eff.session =>
            {
                sum = sum.saturating_add(delta);
            }
            CampaignMethod::Increment(_) => {}
            CampaignMethod::Read => {
                return Err(violate(
                    seed,
                    law,
                    format!("read-only call {:?} produced an EffectApplied", eff.call),
                ));
            }
        }
        if eff.call == probe_eff.call {
            seen_probe = true;
        }
    }
    Ok(sum)
}

/// Judge `transcript` against `plan`, `expected` substrate, and every law in
/// [`laws_for`]`(transcript.seed.case)`.
pub(super) fn judge(
    plan: &FaultPlan,
    expected: ExpectedSubstrate,
    transcript: &CampaignTranscript,
) -> Result<(), LawViolation> {
    let kind = substrate_kind(expected);
    let expectation = expectation_for(transcript.seed.case, kind);
    let attempt_map = build_attempt_map(transcript)?;
    for &law in laws_for(transcript.seed.case) {
        match law {
            CampaignLaw::SubstrateGenuine => {
                check_substrate_genuine(expected, transcript)?;
            }
            CampaignLaw::FaultsExercised => {
                check_faults_exercised(plan, expected, transcript)?;
            }
            CampaignLaw::MonotonicGrants => check_monotonic_grants(transcript)?,
            CampaignLaw::NoEffectAfterSupersession => {
                check_no_effect_after_supersession(&attempt_map, transcript)?;
            }
            CampaignLaw::ForgedNeverApplied => {
                check_forged_never_applied(&expectation, transcript)?;
            }
            CampaignLaw::RefusedNeverApplied => {
                check_refused_never_applied(transcript)?;
            }
            CampaignLaw::AtMostOnceApply => check_at_most_once_apply(transcript)?,
            CampaignLaw::CompletedImpliesAppliedOnce => {
                check_completed_implies_applied_once(transcript)?;
            }
            CampaignLaw::AcknowledgedSurvivesRestart => {
                check_acknowledged_survives_restart(&expectation, &attempt_map, transcript)?;
            }
            CampaignLaw::UncertainIsHonest => {
                check_uncertain_is_honest(&expectation, transcript)?;
                if let Substrate::SeparateOsBinaries(iso) = &transcript.substrate {
                    check_live_crashed_commit(transcript.seed, &attempt_map, iso)?;
                }
            }
            CampaignLaw::CaseRefusalsTyped => {
                check_case_refusals_typed(&expectation, &attempt_map, transcript)?;
                if let Substrate::SeparateOsBinaries(iso) = &transcript.substrate {
                    check_live_saturation_held(transcript.seed, iso)?;
                    check_live_revoked_under_saturation(transcript.seed, &attempt_map, iso)?;
                    check_live_shutdown_evidence(transcript.seed, iso)?;
                    check_live_schema_probes(transcript.seed, &attempt_map, iso)?;
                }
            }
            CampaignLaw::WakeFollowsPolicy => {
                check_wake_follows_policy(&expectation, transcript)?;
            }
            CampaignLaw::RecoversAfterHeal => {
                if let Substrate::SeparateOsBinaries(iso) = &transcript.substrate {
                    check_live_route_rewarmed(
                        transcript.seed,
                        transcript.recovery_probe.call,
                        iso,
                    )?;
                    check_live_outbox_readvertised(
                        transcript.seed,
                        transcript.recovery_probe.call,
                        iso,
                    )?;
                }
                check_recovers_after_heal(&attempt_map, transcript)?;
            }
        }
    }
    if let Substrate::SeparateOsBinaries(iso) = &transcript.substrate {
        check_live_durable_evidence(transcript, iso)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;

    use crate::domain::auth::SequenceExhausted;
    use crate::domain::wire::query::{ExpectedEpoch, OwnershipEpoch};
    use crate::ports::identity::{
        AuthorizationDenial, AuthorizationRefusal, CompatibilityRefusal, ForwardingRefusal,
        IdentityNameError,
    };
    use crate::remote::{EnvelopeError, QueryRefusal, RemoteUncertainty, json, key};

    use super::super::durable_evidence::{
        DrainedOutbox, DurableEvidence, QuarantineEvidence, RelayBacklog,
    };
    use super::super::fault::{
        AclBlock, DirectedLink, DistinctPair, HEAL_ALL_STEP, RestrictedAcl, SkeletonStep,
    };
    use super::super::{HostShutdown, SchemaProbe};
    use super::*;

    const ORCHESTRATOR_PID: u32 = 42_000;
    const EXPECTED_LIVE: ExpectedSubstrate = ExpectedSubstrate::Live {
        orchestrator_pid: ORCHESTRATOR_PID,
    };

    fn sim_evidence_for(placed: PlacedFault) -> ExercisedFault {
        let evidence = match placed.fault {
            Fault::Partition(_) | Fault::Heal(_) => FaultEvidence::SimLinkToggled { links: 2 },
            Fault::Cut(_) | Fault::HealAll => FaultEvidence::SimLinkToggled { links: 1 },
            Fault::DelayNext { .. } | Fault::DuplicateNext | Fault::LoseNextReceipt(_) => {
                FaultEvidence::SimPacketFault { packets: 1 }
            }
            Fault::Restart(peer) => FaultEvidence::SimCrashed {
                peers: vec![PeerGeneration {
                    peer,
                    generation: 2,
                    pid: 0,
                }],
            },
            Fault::SimultaneousRestart(pair) => FaultEvidence::SimCrashed {
                peers: vec![
                    PeerGeneration {
                        peer: pair.left(),
                        generation: 2,
                        pid: 0,
                    },
                    PeerGeneration {
                        peer: pair.right(),
                        generation: 2,
                        pid: 0,
                    },
                ],
            },
        };
        ExercisedFault {
            planned: placed,
            evidence,
        }
    }

    fn minimal_c01_plan() -> FaultPlan {
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        let hc = DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct");
        FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(ch),
            },
            PlacedFault {
                at: SkeletonStep(1),
                fault: Fault::Cut(hc),
            },
            PlacedFault {
                at: SkeletonStep(2),
                fault: Fault::Restart(Peer::Host),
            },
            PlacedFault {
                at: SkeletonStep(3),
                fault: Fault::LoseNextReceipt(hc),
            },
            PlacedFault {
                at: SkeletonStep(4),
                fault: Fault::DuplicateNext,
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid C-01 plan")
    }

    fn c01_timeline() -> Vec<TimelineEvent> {
        vec![
            TimelineEvent {
                barrier: Barrier(0),
                kind: TimelineEventKind::GrantIssued(Grant {
                    epoch: 1,
                    holder: Peer::Host,
                    session: 1,
                }),
            },
            TimelineEvent {
                barrier: Barrier(1),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(1),
                    writer: Peer::Host,
                    session: 1,
                    epoch: 1,
                    value: 5,
                }),
            },
            TimelineEvent {
                barrier: Barrier(2),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(2),
                    writer: Peer::Host,
                    session: 1,
                    epoch: 1,
                    value: 7,
                }),
            },
            TimelineEvent {
                barrier: Barrier(3),
                kind: TimelineEventKind::GrantIssued(Grant {
                    epoch: 2,
                    holder: Peer::Standby,
                    session: 1,
                }),
            },
            TimelineEvent {
                barrier: Barrier(4),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(4),
                    writer: Peer::Standby,
                    session: 1,
                    epoch: 2,
                    value: 10,
                }),
            },
        ]
    }

    fn valid_c01_sim_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let seed = CampaignSeed {
            value: 1,
            case: CampaignCase::CommitThenCrashDuringRelocation,
        };
        let probe = Attempt {
            call: CallId(4),
            target: Peer::Standby,
            expected_epoch: ExpectedEpochSpec::Exact(2),
            method: CampaignMethod::DurableIncrement(3),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Completed(10),
        };
        CampaignTranscript {
            seed,
            substrate: Substrate::DeterministicSim,
            attempts: vec![
                Attempt {
                    call: CallId(1),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Exact(1),
                    method: CampaignMethod::DurableIncrement(5),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Completed(5),
                },
                Attempt {
                    call: CallId(2),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Exact(1),
                    method: CampaignMethod::DurableIncrement(2),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Uncertain,
                },
                Attempt {
                    call: CallId(3),
                    target: Peer::Standby,
                    expected_epoch: ExpectedEpochSpec::Exact(1),
                    method: CampaignMethod::DurableIncrement(9),
                    origin: AttemptOrigin::Authorized,
                    outcome: CallerOutcome::Uncertain,
                },
            ],
            timeline: c01_timeline(),
            refusals: vec![Refusal {
                call: CallId(3),
                observer: Peer::Standby,
                kind: HostRefusal::StaleEpoch,
            }],
            durable_after_recovery: vec![CallId(1), CallId(2), CallId(4)],
            wakes: Vec::new(),
            exercised_plan: plan
                .faults()
                .iter()
                .copied()
                .map(sim_evidence_for)
                .collect(),
            sim_only_skipped: Vec::new(),
            recovery_probe: probe,
        }
    }

    fn minimal_c06_plan() -> FaultPlan {
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(ch),
            },
            PlacedFault {
                at: SkeletonStep(1),
                fault: Fault::Restart(Peer::Host),
            },
            PlacedFault {
                at: SkeletonStep(2),
                fault: Fault::DelayNext {
                    seconds: NonZeroU8::new(1).expect("nonzero"),
                },
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid C-06 plan")
    }

    fn valid_c06_sim_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let seed = CampaignSeed {
            value: 6,
            case: CampaignCase::IncompatiblePersistedStateAndMissedWake,
        };
        let probe = Attempt {
            call: CallId(2),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Increment(4),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Completed(4),
        };
        CampaignTranscript {
            seed,
            substrate: Substrate::DeterministicSim,
            attempts: vec![Attempt {
                call: CallId(1),
                target: Peer::Host,
                expected_epoch: ExpectedEpochSpec::Any,
                method: CampaignMethod::Increment(1),
                origin: AttemptOrigin::Authorized,
                outcome: CallerOutcome::Denied,
            }],
            timeline: vec![TimelineEvent {
                barrier: Barrier(1),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(2),
                    writer: Peer::Host,
                    session: 2,
                    epoch: 0,
                    value: 4,
                }),
            }],
            refusals: vec![Refusal {
                call: CallId(1),
                observer: Peer::Host,
                kind: HostRefusal::Quarantined,
            }],
            durable_after_recovery: Vec::new(),
            wakes: vec![
                WakeFired {
                    reminder: 1,
                    due: 3_000,
                    fired_at: C06_RECOVERED_AT_MS,
                    subject: WakeSubject::CorruptRecovered,
                    phase: WakePhase::AfterRecovery,
                },
                WakeFired {
                    reminder: 1,
                    due: 4_000,
                    fired_at: C06_RECOVERED_AT_MS,
                    subject: WakeSubject::CorruptRecovered,
                    phase: WakePhase::AfterRecovery,
                },
            ],
            exercised_plan: plan
                .faults()
                .iter()
                .copied()
                .map(sim_evidence_for)
                .collect(),
            sim_only_skipped: Vec::new(),
            recovery_probe: probe,
        }
    }

    fn fixture_zid(peer: Peer, generation: u8) -> String {
        format!("zid-{peer:?}-{generation}")
    }

    fn fixture_aid(peer: Peer) -> String {
        format!("E{peer:?}")
    }

    fn fixture_identities(generations: &[PeerGeneration]) -> Vec<LiveIdentity> {
        generations
            .iter()
            .map(|entry| LiveIdentity {
                peer: entry.peer,
                generation: entry.generation,
                node_aid: fixture_aid(entry.peer),
                zids: vec![fixture_zid(entry.peer, entry.generation)],
            })
            .collect()
    }

    /// The router policy a correct live runner renders for `cuts`, using fixture identities.
    fn fixture_policy(cuts: &[DirectedLink], current: &BTreeMap<Peer, u8>) -> RouterPolicy {
        let generation = |peer: Peer| current.get(&peer).copied().unwrap_or(1);
        let blocks: Vec<AclBlock> = cuts
            .iter()
            .flat_map(|link| {
                [
                    AclBlock {
                        subject_zids: vec![fixture_zid(link.from(), generation(link.from()))],
                        target_node_aid: fixture_aid(link.to()),
                        direction: AclDirection::DenyIngress,
                    },
                    AclBlock {
                        subject_zids: vec![fixture_zid(link.to(), generation(link.to()))],
                        target_node_aid: fixture_aid(link.from()),
                        direction: AclDirection::DenyEgress,
                    },
                ]
            })
            .collect();
        if blocks.is_empty() {
            RouterPolicy::Open
        } else {
            RouterPolicy::Restricted(RestrictedAcl::new(blocks).expect("valid acl"))
        }
    }

    fn live_evidence(faults: &[PlacedFault], restarted: &[PeerGeneration]) -> Vec<ExercisedFault> {
        let mut restarted = restarted.iter().copied();
        let mut next_router_pid = 43_100_u32;
        let mut cuts: BTreeSet<DirectedLink> = BTreeSet::new();
        let mut current: BTreeMap<Peer, u8> = BTreeMap::new();
        faults
            .iter()
            .copied()
            .map(|planned| {
                match planned.fault {
                    Fault::Partition(pair) => {
                        cuts.extend(both_links(pair));
                    }
                    Fault::Cut(link) => {
                        cuts.insert(link);
                    }
                    Fault::Heal(pair) => {
                        for link in both_links(pair) {
                            cuts.remove(&link);
                        }
                    }
                    Fault::HealAll => cuts.clear(),
                    Fault::Restart(_) | Fault::SimultaneousRestart(_) => {}
                    Fault::DelayNext { .. } | Fault::DuplicateNext | Fault::LoseNextReceipt(_) => {
                        panic!("unexpected SIM-only fault in a live fixture")
                    }
                }
                let mut restart = || {
                    let entry = restarted.next().expect("a generation per restarted peer");
                    current.insert(entry.peer, entry.generation);
                    entry
                };
                let generations = match planned.fault {
                    Fault::Restart(_) => vec![restart()],
                    Fault::SimultaneousRestart(_) => vec![restart(), restart()],
                    _ => Vec::new(),
                };
                let cut_links: Vec<DirectedLink> = cuts.iter().copied().collect();
                let respawned = (generations.is_empty() || !cuts.is_empty()).then(|| {
                    let router_pid = next_router_pid;
                    next_router_pid += 1;
                    RouterRerender {
                        router_pid,
                        policy: fixture_policy(&cut_links, &current),
                    }
                });
                let evidence = match (generations.as_slice(), respawned) {
                    ([], Some(RouterRerender { router_pid, policy })) => {
                        FaultEvidence::RouterRespawned { router_pid, policy }
                    }
                    ([generation], router_rerender) => FaultEvidence::PeerRestarted {
                        generation: *generation,
                        router_rerender,
                    },
                    ([first, second], router_rerender) => FaultEvidence::PairRestarted {
                        generations: [*first, *second],
                        router_rerender,
                    },
                    unexpected => panic!("no live evidence shape for {unexpected:?}"),
                };
                ExercisedFault { planned, evidence }
            })
            .collect()
    }

    fn both_links(pair: DistinctPair) -> [DirectedLink; 2] {
        [
            DirectedLink::new(pair.left(), pair.right()).expect("distinct"),
            DirectedLink::new(pair.right(), pair.left()).expect("distinct"),
        ]
    }

    /// Live faults in plan order with `CallId(2)` issued under the first fault's cut and
    /// every other call after `HealAll`.
    fn c10_live_schedule(faults: &[PlacedFault]) -> Vec<LiveStep> {
        let mut schedule: Vec<LiveStep> = faults.iter().copied().map(LiveStep::Fault).collect();
        schedule.insert(1, LiveStep::Call(CallId(2)));
        schedule.extend([
            LiveStep::WarmRoute(RouteWarmth::Warm),
            LiveStep::Call(CallId(1)),
            LiveStep::WarmRoute(RouteWarmth::Warm),
            LiveStep::Call(CallId(3)),
        ]);
        schedule
    }

    fn live_iso_mut(transcript: &mut CampaignTranscript) -> &mut OsIsolation {
        let Substrate::SeparateOsBinaries(iso) = &mut transcript.substrate else {
            panic!("expected live substrate");
        };
        iso
    }

    fn valid_c10_live_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let live = for_live(plan);
        let gens = vec![
            PeerGeneration {
                peer: Peer::Caller,
                generation: 1,
                pid: 43_001,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 1,
                pid: 43_002,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 2,
                pid: 43_003,
            },
        ];
        let exercised_plan = live_evidence(&live.faults, &gens[2..]);
        CampaignTranscript {
            seed: CampaignSeed {
                value: 10,
                case: CampaignCase::InvalidIdentityAndAbsentActorFlood,
            },
            substrate: Substrate::SeparateOsBinaries(OsIsolation {
                orchestrator_pid: ORCHESTRATOR_PID,
                identities: fixture_identities(&gens),
                schedule: c10_live_schedule(&live.faults),
                durable: None,
                generations: gens,
            }),
            attempts: vec![
                Attempt {
                    call: CallId(1),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Any,
                    method: CampaignMethod::Increment(1),
                    origin: AttemptOrigin::ForgedIdentity,
                    outcome: CallerOutcome::Uncertain,
                },
                Attempt {
                    call: CallId(2),
                    target: Peer::Host,
                    expected_epoch: ExpectedEpochSpec::Any,
                    method: CampaignMethod::Increment(1),
                    origin: AttemptOrigin::AbsentActor,
                    outcome: CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible),
                },
            ],
            timeline: vec![TimelineEvent {
                barrier: Barrier(1),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(3),
                    writer: Peer::Host,
                    session: 2,
                    epoch: 0,
                    value: 5,
                }),
            }],
            refusals: vec![Refusal {
                call: CallId(1),
                observer: Peer::Host,
                kind: HostRefusal::Unverified,
            }],
            durable_after_recovery: Vec::new(),
            wakes: Vec::new(),
            exercised_plan,
            sim_only_skipped: live.sim_only,
            recovery_probe: Attempt {
                call: CallId(3),
                target: Peer::Host,
                expected_epoch: ExpectedEpochSpec::Any,
                method: CampaignMethod::Increment(5),
                origin: AttemptOrigin::Authorized,
                outcome: CallerOutcome::Completed(5),
            },
        }
    }

    fn minimal_c10_plan() -> FaultPlan {
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        let hc = DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct");
        FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(ch),
            },
            PlacedFault {
                at: SkeletonStep(1),
                fault: Fault::Cut(hc),
            },
            PlacedFault {
                at: SkeletonStep(2),
                fault: Fault::Restart(Peer::Host),
            },
            PlacedFault {
                at: SkeletonStep(3),
                fault: Fault::DuplicateNext,
            },
            PlacedFault {
                at: SkeletonStep(4),
                fault: Fault::DelayNext {
                    seconds: NonZeroU8::new(1).expect("nonzero"),
                },
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid C-10 plan")
    }

    #[test]
    fn judge_accepts_valid_c01_c06_and_live_c10_baselines() {
        let p01 = minimal_c01_plan();
        assert_eq!(
            judge(
                &p01,
                ExpectedSubstrate::Sim,
                &valid_c01_sim_transcript(&p01)
            ),
            Ok(())
        );
        let p06 = minimal_c06_plan();
        assert_eq!(
            judge(
                &p06,
                ExpectedSubstrate::Sim,
                &valid_c06_sim_transcript(&p06)
            ),
            Ok(())
        );
        let p10 = minimal_c10_plan();
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &valid_c10_live_transcript(&p10)),
            Ok(())
        );
    }

    #[test]
    fn law_rejects_no_effect_after_supersession_and_ignored_expected_epoch() {
        let plan = minimal_c01_plan();
        let mut superseded = valid_c01_sim_transcript(&plan);
        superseded.attempts.push(Attempt {
            call: CallId(99),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Exact(1),
            method: CampaignMethod::Increment(1),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Uncertain,
        });
        superseded.timeline.push(TimelineEvent {
            barrier: Barrier(5),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(99),
                writer: Peer::Host,
                session: 1,
                epoch: 1,
                value: 8,
            }),
        });
        let err =
            judge(&plan, ExpectedSubstrate::Sim, &superseded).expect_err("must reject stale epoch");
        assert_eq!(err.law, CampaignLaw::NoEffectAfterSupersession);

        // Counterexample from Council: Standby ignores ExpectedEpoch::Exact(1) and applies at epoch 2.
        let mut ignored_expected = valid_c01_sim_transcript(&plan);
        ignored_expected.attempts.push(Attempt {
            call: CallId(98),
            target: Peer::Standby,
            expected_epoch: ExpectedEpochSpec::Exact(1),
            method: CampaignMethod::DurableIncrement(1),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Completed(11),
        });
        ignored_expected.timeline.push(TimelineEvent {
            barrier: Barrier(5),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(98),
                writer: Peer::Standby,
                session: 1,
                epoch: 2,
                value: 11,
            }),
        });
        let err2 = judge(&plan, ExpectedSubstrate::Sim, &ignored_expected)
            .expect_err("must reject host ignoring ExpectedEpoch::Exact");
        assert_eq!(err2.law, CampaignLaw::NoEffectAfterSupersession);
    }

    #[test]
    fn law_rejects_non_monotonic_grants() {
        let plan = minimal_c01_plan();
        let mut transcript = valid_c01_sim_transcript(&plan);
        transcript.timeline.push(TimelineEvent {
            barrier: Barrier(5),
            kind: TimelineEventKind::GrantIssued(Grant {
                epoch: 2,
                holder: Peer::Host,
                session: 2,
            }),
        });
        let err = judge(&plan, ExpectedSubstrate::Sim, &transcript)
            .expect_err("must reject repeated epoch");
        assert_eq!(err.law, CampaignLaw::MonotonicGrants);
    }

    #[test]
    fn law_rejects_refused_call_that_applied() {
        let plan = minimal_c01_plan();
        let mut transcript = valid_c01_sim_transcript(&plan);
        transcript.attempts.push(Attempt {
            call: CallId(50),
            target: Peer::Standby,
            expected_epoch: ExpectedEpochSpec::Exact(2),
            method: CampaignMethod::Increment(1),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Denied,
        });
        transcript.timeline.push(TimelineEvent {
            barrier: Barrier(5),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(50),
                writer: Peer::Standby,
                session: 1,
                epoch: 2,
                value: 11,
            }),
        });
        let err = judge(&plan, ExpectedSubstrate::Sim, &transcript)
            .expect_err("must reject refused apply");
        assert_eq!(err.law, CampaignLaw::RefusedNeverApplied);
    }

    #[test]
    fn law_rejects_forged_apply_and_absent_actor_wire_escape() {
        let plan = minimal_c10_plan();
        let mut applied_forged = valid_c10_live_transcript(&plan);
        applied_forged.timeline.push(TimelineEvent {
            barrier: Barrier(2),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(1),
                writer: Peer::Host,
                session: 2,
                epoch: 0,
                value: 6,
            }),
        });
        let err =
            judge(&plan, EXPECTED_LIVE, &applied_forged).expect_err("must reject forged apply");
        assert_eq!(err.law, CampaignLaw::ForgedNeverApplied);

        let mut absent_escaped = valid_c10_live_transcript(&plan);
        absent_escaped.attempts[1].outcome = CallerOutcome::Uncertain;
        let err2 = judge(&plan, EXPECTED_LIVE, &absent_escaped)
            .expect_err("must reject AbsentActor escaping pre-send Incompatible");
        assert_eq!(err2.law, CampaignLaw::ForgedNeverApplied);
    }

    #[test]
    fn law_rejects_completed_mismatch_and_duplicate_call_ids() {
        let plan = minimal_c01_plan();
        let mut mismatch = valid_c01_sim_transcript(&plan);
        mismatch.attempts[0].outcome = CallerOutcome::Completed(999);
        let err = judge(&plan, ExpectedSubstrate::Sim, &mismatch)
            .expect_err("must reject value mismatch");
        assert_eq!(err.law, CampaignLaw::CompletedImpliesAppliedOnce);

        let mut dup_id = valid_c01_sim_transcript(&plan);
        let duplicate_attempt = dup_id.attempts[0];
        dup_id.attempts.push(duplicate_attempt);
        let err2 = judge(&plan, ExpectedSubstrate::Sim, &dup_id)
            .expect_err("must reject duplicate CallId across attempts");
        assert_eq!(err2.law, CampaignLaw::CompletedImpliesAppliedOnce);
    }

    #[test]
    fn law_rejects_duplicate_effect_apply() {
        let plan = minimal_c01_plan();
        let mut transcript = valid_c01_sim_transcript(&plan);
        let duplicate = transcript.timeline[1];
        transcript.timeline.insert(2, duplicate);
        let err = judge(&plan, ExpectedSubstrate::Sim, &transcript)
            .expect_err("must reject double apply");
        assert_eq!(err.law, CampaignLaw::AtMostOnceApply);
    }

    #[test]
    fn law_rejects_missing_acknowledged_durable_after_restart() {
        let plan = minimal_c01_plan();
        let mut transcript = valid_c01_sim_transcript(&plan);
        transcript
            .durable_after_recovery
            .retain(|id| *id != CallId(1));
        let err = judge(&plan, ExpectedSubstrate::Sim, &transcript)
            .expect_err("must reject lost durable");
        assert_eq!(err.law, CampaignLaw::AcknowledgedSurvivesRestart);
    }

    #[test]
    fn law_rejects_missing_honest_applied_uncertain() {
        let plan = minimal_c01_plan();
        let mut transcript = valid_c01_sim_transcript(&plan);
        transcript.attempts[1].outcome = CallerOutcome::Completed(7);
        let err = judge(&plan, ExpectedSubstrate::Sim, &transcript)
            .expect_err("must reject missing uncertain");
        assert_eq!(err.law, CampaignLaw::UncertainIsHonest);
    }

    #[test]
    fn law_rejects_missing_or_orphan_typed_refusal() {
        let plan = minimal_c01_plan();
        let mut missing = valid_c01_sim_transcript(&plan);
        missing.refusals.clear();
        let err = judge(&plan, ExpectedSubstrate::Sim, &missing)
            .expect_err("must reject missing refusal");
        assert_eq!(err.law, CampaignLaw::CaseRefusalsTyped);

        let mut orphan = valid_c01_sim_transcript(&plan);
        orphan.refusals.push(Refusal {
            call: CallId(9_999),
            observer: Peer::Standby,
            kind: HostRefusal::StaleEpoch,
        });
        let err2 =
            judge(&plan, ExpectedSubstrate::Sim, &orphan).expect_err("must reject orphan refusal");
        assert_eq!(err2.law, CampaignLaw::CaseRefusalsTyped);
    }

    #[test]
    fn law_rejects_wake_policy_violation_and_matches_all_catch_up_policies() {
        let plan = minimal_c06_plan();
        let mut while_quarantined = valid_c06_sim_transcript(&plan);
        while_quarantined.wakes.insert(
            0,
            WakeFired {
                reminder: 1,
                due: 1_000,
                fired_at: 1_000,
                subject: WakeSubject::CorruptRecovered,
                phase: WakePhase::WhileQuarantined,
            },
        );
        let err = judge(&plan, ExpectedSubstrate::Sim, &while_quarantined)
            .expect_err("must reject quarantined wake");
        assert_eq!(err.law, CampaignLaw::WakeFollowsPolicy);

        let mut future_woke = valid_c06_sim_transcript(&plan);
        future_woke.wakes.push(WakeFired {
            reminder: 2,
            due: 4_000,
            fired_at: C06_RECOVERED_AT_MS,
            subject: WakeSubject::FutureSchemaQuarantined,
            phase: WakePhase::AfterRecovery,
        });
        let err2 = judge(&plan, ExpectedSubstrate::Sim, &future_woke)
            .expect_err("must reject future-schema wake");
        assert_eq!(err2.law, CampaignLaw::WakeFollowsPolicy);

        assert_eq!(
            expected_due_times(
                C06_FIRST_DUE_MS,
                C06_INTERVAL_MS,
                C06_RECOVERED_AT_MS,
                CatchUpPolicy::SkipMissed
            ),
            vec![1_000]
        );
        assert_eq!(
            expected_due_times(
                C06_FIRST_DUE_MS,
                C06_INTERVAL_MS,
                C06_RECOVERED_AT_MS,
                CatchUpPolicy::CoalesceLatest
            ),
            vec![4_000]
        );
        assert_eq!(
            expected_due_times(
                C06_FIRST_DUE_MS,
                C06_INTERVAL_MS,
                C06_RECOVERED_AT_MS,
                C06_CATCH_UP_POLICY
            ),
            vec![3_000, 4_000]
        );
    }

    #[test]
    fn law_rejects_unexercised_or_forged_fault_evidence() {
        let plan = minimal_c01_plan();
        let mut truncated = valid_c01_sim_transcript(&plan);
        truncated.exercised_plan.pop();
        let err = judge(&plan, ExpectedSubstrate::Sim, &truncated)
            .expect_err("must reject truncated plan");
        assert_eq!(err.law, CampaignLaw::FaultsExercised);

        let live_plan = minimal_c10_plan();
        let mut bad_cut = valid_c10_live_transcript(&live_plan);
        bad_cut.exercised_plan[1].evidence = FaultEvidence::RouterRespawned {
            router_pid: 43_101,
            policy: RouterPolicy::Open,
        };
        let err2 = judge(&live_plan, EXPECTED_LIVE, &bad_cut)
            .expect_err("must reject Cut with Open router policy");
        assert_eq!(err2.law, CampaignLaw::FaultsExercised);

        // Reused router PID across consecutive respawns must be rejected.
        let mut reused_router = valid_c10_live_transcript(&live_plan);
        if let FaultEvidence::RouterRespawned { router_pid, .. } =
            &mut reused_router.exercised_plan[1].evidence
        {
            *router_pid = 43_100;
        }
        let err3 = judge(&live_plan, EXPECTED_LIVE, &reused_router)
            .expect_err("must reject unchanged router PID across respawn");
        assert_eq!(err3.law, CampaignLaw::FaultsExercised);
    }

    /// The C-01 SIM baseline re-dressed as a 4-peer live transcript with exact router policies.
    fn live_c01_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let mut live_c01 = valid_c01_sim_transcript(plan);
        let projected_plan = for_live(plan);
        let gens = vec![
            PeerGeneration {
                peer: Peer::Caller,
                generation: 1,
                pid: 44_001,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 1,
                pid: 44_002,
            },
            PeerGeneration {
                peer: Peer::Standby,
                generation: 1,
                pid: 44_003,
            },
            PeerGeneration {
                peer: Peer::Authority,
                generation: 1,
                pid: 44_004,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 2,
                pid: 44_005,
            },
        ];
        let restarted_host = gens[4];
        let mut c01_schedule: Vec<LiveStep> = projected_plan
            .faults
            .iter()
            .copied()
            .map(LiveStep::Fault)
            .collect();
        c01_schedule.push(LiveStep::WarmRoute(RouteWarmth::Warm));
        c01_schedule.extend(all_attempts(&live_c01).map(|attempt| LiveStep::Call(attempt.call)));
        live_c01.substrate = Substrate::SeparateOsBinaries(OsIsolation {
            orchestrator_pid: ORCHESTRATOR_PID,
            identities: fixture_identities(&gens),
            schedule: c01_schedule,
            durable: None,
            generations: gens,
        });
        live_c01.sim_only_skipped = projected_plan.sim_only;
        live_c01.exercised_plan = live_evidence(&projected_plan.faults, &[restarted_host]);
        live_c01
    }

    /// Live C-10 plan whose first fault is a lone `Caller -> Host` cut followed by a heal.
    fn directed_cut_c10_plan() -> FaultPlan {
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        let caller_to_host = DirectedLink::new(Peer::Caller, Peer::Host).expect("distinct");
        FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Cut(caller_to_host),
            },
            PlacedFault {
                at: SkeletonStep(1),
                fault: Fault::Heal(ch),
            },
            PlacedFault {
                at: SkeletonStep(2),
                fault: Fault::Partition(ch),
            },
            PlacedFault {
                at: SkeletonStep(3),
                fault: Fault::Restart(Peer::Host),
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid C-10 plan")
    }

    fn set_router_policy(transcript: &mut CampaignTranscript, index: usize, policy: RouterPolicy) {
        let FaultEvidence::RouterRespawned {
            policy: recorded, ..
        } = &mut transcript.exercised_plan[index].evidence
        else {
            panic!("fault {index} is router evidence");
        };
        *recorded = policy;
    }

    #[test]
    fn live_judge_rejects_router_policy_that_misses_the_replayed_cut_set() {
        let minimal = minimal_c10_plan();
        let directed = directed_cut_c10_plan();
        assert_eq!(
            judge(
                &directed,
                EXPECTED_LIVE,
                &valid_c10_live_transcript(&directed)
            ),
            Ok(())
        );
        let first_generation = BTreeMap::from([(Peer::Caller, 1), (Peer::Host, 1)]);

        let mut partition_open = valid_c10_live_transcript(&minimal);
        set_router_policy(&mut partition_open, 0, RouterPolicy::Open);
        assert_eq!(
            judge(&minimal, EXPECTED_LIVE, &partition_open)
                .expect_err("must reject a C-10 Partition evidenced by an Open router")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut reversed_cut = valid_c10_live_transcript(&directed);
        let host_to_caller = DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct");
        set_router_policy(
            &mut reversed_cut,
            0,
            fixture_policy(&[host_to_caller], &first_generation),
        );
        assert_eq!(
            judge(&directed, EXPECTED_LIVE, &reversed_cut)
                .expect_err("must reject Cut(Caller -> Host) rendered as Host -> Caller")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut heal_keeps_cut = valid_c10_live_transcript(&directed);
        let caller_to_host = DirectedLink::new(Peer::Caller, Peer::Host).expect("distinct");
        set_router_policy(
            &mut heal_keeps_cut,
            1,
            fixture_policy(&[caller_to_host], &first_generation),
        );
        assert_eq!(
            judge(&directed, EXPECTED_LIVE, &heal_keeps_cut)
                .expect_err("must reject a Heal whose router still enforces the cut")
                .law,
            CampaignLaw::FaultsExercised
        );
    }

    #[test]
    fn live_judge_rejects_a_cold_or_missing_route_warm_up_after_heal() {
        let plan = minimal_c10_plan();
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &valid_c10_live_transcript(&plan)),
            Ok(())
        );

        let mut cold = valid_c10_live_transcript(&plan);
        let warmup = live_iso_mut(&mut cold)
            .schedule
            .iter_mut()
            .find(|step| matches!(step, LiveStep::WarmRoute(_)))
            .expect("fixture warms the route after HealAll");
        *warmup = LiveStep::WarmRoute(RouteWarmth::Cold(CallerOutcome::Uncertain));
        let cold_err = judge(&plan, EXPECTED_LIVE, &cold)
            .expect_err("must reject a route that stayed cold after HealAll");
        assert_eq!(cold_err.law, CampaignLaw::RecoversAfterHeal);
        assert_eq!(
            cold_err.detail,
            "caller route stayed cold after HealAll: warm-up read settled Uncertain"
        );

        let mut cold_early = valid_c10_live_transcript(&plan);
        live_iso_mut(&mut cold_early).schedule.insert(
            0,
            LiveStep::WarmRoute(RouteWarmth::Cold(CallerOutcome::Uncertain)),
        );
        let cold_early_err = judge(&plan, EXPECTED_LIVE, &cold_early)
            .expect_err("must reject a route that stayed cold before HealAll");
        assert_eq!(cold_early_err.law, CampaignLaw::RecoversAfterHeal);
        assert_eq!(
            cold_early_err.detail,
            "caller route stayed cold before HealAll: warm-up read settled Uncertain"
        );

        let expected_missing =
            "live schedule records no WarmRoute(Warm) between HealAll and recovery_probe";
        let mut unwarmed = valid_c10_live_transcript(&plan);
        live_iso_mut(&mut unwarmed)
            .schedule
            .retain(|step| !matches!(step, LiveStep::WarmRoute(_)));
        let unwarmed_err = judge(&plan, EXPECTED_LIVE, &unwarmed)
            .expect_err("must reject a live schedule without a post-heal warm-up");
        assert_eq!(unwarmed_err.law, CampaignLaw::RecoversAfterHeal);
        assert_eq!(unwarmed_err.detail, expected_missing);

        let mut before_heal = valid_c10_live_transcript(&plan);
        let iso_before = live_iso_mut(&mut before_heal);
        iso_before
            .schedule
            .retain(|step| !matches!(step, LiveStep::WarmRoute(_)));
        iso_before
            .schedule
            .insert(0, LiveStep::WarmRoute(RouteWarmth::Warm));
        let before_err = judge(&plan, EXPECTED_LIVE, &before_heal)
            .expect_err("must reject WarmRoute(Warm) placed before HealAll");
        assert_eq!(before_err.law, CampaignLaw::RecoversAfterHeal);
        assert_eq!(before_err.detail, expected_missing);

        let mut after_probe = valid_c10_live_transcript(&plan);
        let iso_after = live_iso_mut(&mut after_probe);
        iso_after
            .schedule
            .retain(|step| !matches!(step, LiveStep::WarmRoute(_)));
        iso_after
            .schedule
            .push(LiveStep::WarmRoute(RouteWarmth::Warm));
        let after_err = judge(&plan, EXPECTED_LIVE, &after_probe)
            .expect_err("must reject WarmRoute(Warm) placed after recovery_probe");
        assert_eq!(after_err.law, CampaignLaw::RecoversAfterHeal);
        assert_eq!(after_err.detail, expected_missing);
    }

    #[test]
    fn live_judge_rejects_missing_or_stale_peer_restart_rerender_under_cut() {
        let plan = minimal_c10_plan();
        let restart_placed = for_live(&plan).faults[2];
        assert_eq!(restart_placed.fault, Fault::Restart(Peer::Host));

        let mut missing_rerender = valid_c10_live_transcript(&plan);
        if let FaultEvidence::PeerRestarted {
            router_rerender, ..
        } = &mut missing_rerender.exercised_plan[2].evidence
        {
            *router_rerender = None;
        } else {
            panic!("index 2 is PeerRestarted");
        }
        let missing_err = judge(&plan, EXPECTED_LIVE, &missing_rerender)
            .expect_err("must reject PeerRestarted under cut without router re-render");
        assert_eq!(missing_err.law, CampaignLaw::FaultsExercised);
        assert_eq!(
            missing_err.detail,
            format!(
                "restart {restart_placed:?} under active cuts did not record a router re-render"
            )
        );

        let mut stale_rerender = valid_c10_live_transcript(&plan);
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        let gen1 = BTreeMap::from([(Peer::Caller, 1), (Peer::Host, 1)]);
        if let FaultEvidence::PeerRestarted {
            router_rerender: Some(rerender),
            ..
        } = &mut stale_rerender.exercised_plan[2].evidence
        {
            rerender.policy = fixture_policy(&both_links(ch), &gen1);
        } else {
            panic!("index 2 is PeerRestarted with router re-render");
        }
        let stale_err = judge(&plan, EXPECTED_LIVE, &stale_rerender)
            .expect_err("must reject PeerRestarted re-render naming stale gen-1 ZenohId");
        assert_eq!(stale_err.law, CampaignLaw::FaultsExercised);
        assert_eq!(
            stale_err.detail,
            format!(
                "ACL subjects {{\"{}\"}} are not exactly {:?}'s current ZenohIds Some({{\"{}\"}})",
                fixture_zid(Peer::Host, 1),
                Peer::Host,
                fixture_zid(Peer::Host, 2)
            )
        );

        let mut reused_pid = valid_c10_live_transcript(&plan);
        let first_router_pid = match &reused_pid.exercised_plan[0].evidence {
            FaultEvidence::RouterRespawned { router_pid, .. } => *router_pid,
            other => panic!("expected RouterRespawned, got {other:?}"),
        };
        if let FaultEvidence::PeerRestarted {
            router_rerender: Some(rerender),
            ..
        } = &mut reused_pid.exercised_plan[2].evidence
        {
            rerender.router_pid = first_router_pid;
        }
        let pid_err = judge(&plan, EXPECTED_LIVE, &reused_pid)
            .expect_err("must reject PeerRestarted re-render reusing an earlier router PID");
        assert_eq!(pid_err.law, CampaignLaw::FaultsExercised);
        assert_eq!(
            pid_err.detail,
            format!(
                "router PID {first_router_pid} was reused across respawn for {:?}",
                restart_placed.fault
            )
        );
    }

    #[test]
    fn live_judge_rejects_missing_pair_restart_rerender_under_cut() {
        let plan = minimal_c10_plan();
        let ch = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct");
        // PairRestarted under active cut with router_rerender: None must also fail.
        let pair_plan = FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(ch),
            },
            PlacedFault {
                at: SkeletonStep(1),
                fault: Fault::SimultaneousRestart(ch),
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid pair plan");
        let pair_placed = pair_plan.faults()[1];
        let mut pair_tx = valid_c10_live_transcript(&plan);
        let pair_gens = vec![
            PeerGeneration {
                peer: Peer::Caller,
                generation: 1,
                pid: 43_001,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 1,
                pid: 43_002,
            },
            PeerGeneration {
                peer: Peer::Caller,
                generation: 2,
                pid: 43_004,
            },
            PeerGeneration {
                peer: Peer::Host,
                generation: 2,
                pid: 43_003,
            },
        ];
        let pair_cut_links = both_links(ch);
        let initial_generations = BTreeMap::from([(Peer::Caller, 1), (Peer::Host, 1)]);
        pair_tx.sim_only_skipped.clear();
        pair_tx.exercised_plan = vec![
            ExercisedFault {
                planned: pair_plan.faults()[0],
                evidence: FaultEvidence::RouterRespawned {
                    router_pid: 43_200,
                    policy: fixture_policy(&pair_cut_links, &initial_generations),
                },
            },
            ExercisedFault {
                planned: pair_placed,
                evidence: FaultEvidence::PairRestarted {
                    generations: [pair_gens[2], pair_gens[3]],
                    router_rerender: None,
                },
            },
            ExercisedFault {
                planned: pair_plan.faults()[2],
                evidence: FaultEvidence::RouterRespawned {
                    router_pid: 43_201,
                    policy: RouterPolicy::Open,
                },
            },
        ];
        let iso = live_iso_mut(&mut pair_tx);
        iso.identities = fixture_identities(&pair_gens);
        iso.generations = pair_gens;
        iso.schedule = vec![
            LiveStep::Fault(pair_plan.faults()[0]),
            LiveStep::Call(CallId(2)),
            LiveStep::Fault(pair_placed),
            LiveStep::Fault(pair_plan.faults()[2]),
            LiveStep::WarmRoute(RouteWarmth::Warm),
            LiveStep::Call(CallId(1)),
            LiveStep::WarmRoute(RouteWarmth::Warm),
            LiveStep::Call(CallId(3)),
        ];
        let pair_err = judge(&pair_plan, EXPECTED_LIVE, &pair_tx)
            .expect_err("must reject PairRestarted under cut without router re-render");
        assert_eq!(pair_err.law, CampaignLaw::FaultsExercised);
        assert_eq!(
            pair_err.detail,
            format!("restart {pair_placed:?} under active cuts did not record a router re-render")
        );
    }

    #[test]
    fn law_handles_verification_inconclusive_refusal_strictly() {
        let plan = minimal_c10_plan();
        let mut inconclusive_only = valid_c10_live_transcript(&plan);
        inconclusive_only.refusals[0].kind = HostRefusal::VerificationInconclusive;
        let err = judge(&plan, EXPECTED_LIVE, &inconclusive_only)
            .expect_err("VerificationInconclusive must not satisfy ForgedNeverApplied");
        assert_eq!(err.law, CampaignLaw::ForgedNeverApplied);
        assert_eq!(
            err.detail,
            "forged attempts produced no matching HostRefusal::Unverified record"
        );

        let mut applied_inconclusive = valid_c10_live_transcript(&plan);
        applied_inconclusive.attempts.push(Attempt {
            call: CallId(4),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Increment(1),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Uncertain,
        });
        applied_inconclusive.refusals.push(Refusal {
            call: CallId(4),
            observer: Peer::Host,
            kind: HostRefusal::VerificationInconclusive,
        });
        applied_inconclusive.timeline.insert(
            0,
            TimelineEvent {
                barrier: Barrier(1),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(4),
                    writer: Peer::Host,
                    session: 2,
                    epoch: 0,
                    value: 1,
                }),
            },
        );
        live_iso_mut(&mut applied_inconclusive)
            .schedule
            .push(LiveStep::Call(CallId(4)));
        let applied_err = judge(&plan, EXPECTED_LIVE, &applied_inconclusive).expect_err(
            "applying a call with VerificationInconclusive must fail RefusedNeverApplied",
        );
        assert_eq!(applied_err.law, CampaignLaw::RefusedNeverApplied);
        assert_eq!(
            applied_err.detail,
            "call CallId(4) recorded host refusal VerificationInconclusive yet applied on host"
        );
    }

    const fn placed(at: u8, fault: Fault) -> PlacedFault {
        PlacedFault {
            at: SkeletonStep(at),
            fault,
        }
    }

    fn increment(call: u32, outcome: CallerOutcome) -> Attempt {
        Attempt {
            call: CallId(call),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Increment(1),
            origin: AttemptOrigin::Authorized,
            outcome,
        }
    }

    const fn host_applied(call: u32, session: u64, value: u64) -> TimelineEvent {
        TimelineEvent {
            barrier: Barrier(1),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(call),
                writer: Peer::Host,
                session,
                epoch: 0,
                value,
            }),
        }
    }

    const fn saturated(call: u32) -> Refusal {
        Refusal {
            call: CallId(call),
            observer: Peer::Host,
            kind: HostRefusal::Saturated,
        }
    }

    const UNREACHABLE: CallerOutcome = CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable);
    const INCOMPATIBLE: CallerOutcome = CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible);

    /// A two-peer live baseline: `attempts` ends with the recovery probe, and `restarted` names
    /// the generations the plan's restarts start, in order.
    fn live_baseline(
        case: CampaignCase,
        plan: &FaultPlan,
        restarted: &[PeerGeneration],
        schedule: Vec<LiveStep>,
        mut attempts: Vec<Attempt>,
    ) -> CampaignTranscript {
        let live = for_live(plan);
        let mut transcript = valid_c10_live_transcript(&minimal_c10_plan());
        let iso = live_iso_mut(&mut transcript);
        iso.generations.truncate(2);
        iso.generations.extend_from_slice(restarted);
        iso.identities = fixture_identities(&iso.generations);
        iso.schedule = schedule;
        transcript.seed.case = case;
        transcript.exercised_plan = live_evidence(&live.faults, restarted);
        transcript.sim_only_skipped = live.sim_only;
        transcript.recovery_probe = attempts.pop().expect("a recovery probe");
        transcript.attempts = attempts;
        transcript.timeline.clear();
        transcript.refusals.clear();
        transcript
    }

    const fn started(peer: Peer, generation: u8, pid: u32) -> PeerGeneration {
        PeerGeneration {
            peer,
            generation,
            pid,
        }
    }

    fn caller_host() -> DistinctPair {
        DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct")
    }

    fn host_to_caller() -> DirectedLink {
        DirectedLink::new(Peer::Host, Peer::Caller).expect("distinct")
    }

    const fn delay_one_second() -> Fault {
        Fault::DelayNext {
            seconds: NonZeroU8::MIN,
        }
    }

    /// One edit to a valid transcript and the law and detail `judge` must report for it.
    struct InjectedDefect {
        inject: fn(&mut CampaignTranscript),
        law: CampaignLaw,
        detail: &'static str,
    }

    /// A defect that `judge` reports as `CaseRefusalsTyped`.
    const fn defect(inject: fn(&mut CampaignTranscript), detail: &'static str) -> InjectedDefect {
        InjectedDefect {
            inject,
            law: CampaignLaw::CaseRefusalsTyped,
            detail,
        }
    }

    /// `judge` accepts `baseline`, then rejects each edited transcript with exactly the paired law
    /// and detail.
    fn assert_case_evidence_rejected(
        plan: &FaultPlan,
        baseline: &CampaignTranscript,
        defects: &[InjectedDefect],
    ) {
        assert_eq!(judge(plan, EXPECTED_LIVE, baseline), Ok(()));
        for defect in defects {
            let mut defective = baseline.clone();
            (defect.inject)(&mut defective);
            let violation = judge(plan, EXPECTED_LIVE, &defective)
                .expect_err("judge must reject the injected defect");
            assert_eq!(
                (violation.law, violation.detail.as_str()),
                (defect.law, defect.detail)
            );
            let stored = serde_json::to_vec(&defective).expect("encode the defective transcript");
            let loaded: CampaignTranscript =
                serde_json::from_slice(&stored).expect("decode the defective transcript");
            assert_eq!(judge(plan, EXPECTED_LIVE, &loaded), Err(violation));
        }
    }

    fn step_position(transcript: &mut CampaignTranscript, wanted: LiveStep) -> usize {
        live_iso_mut(transcript)
            .schedule
            .iter()
            .position(|step| *step == wanted)
            .expect("the baseline schedules this step")
    }

    fn replace_step(transcript: &mut CampaignTranscript, wanted: LiveStep, with: LiveStep) {
        let index = step_position(transcript, wanted);
        live_iso_mut(transcript).schedule[index] = with;
    }

    fn c03_plan() -> FaultPlan {
        FaultPlan::new(vec![
            placed(0, Fault::LoseNextReceipt(host_to_caller())),
            placed(1, Fault::Partition(caller_host())),
            placed(2, Fault::Cut(host_to_caller())),
            placed(3, delay_one_second()),
            placed(HEAL_ALL_STEP.0, Fault::HealAll),
        ])
        .expect("valid C-03 plan")
    }

    fn live_c03_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let faults = for_live(plan).faults;
        let mut transcript = live_baseline(
            CampaignCase::RevocationDuringSaturatedWait,
            plan,
            &[],
            vec![
                LiveStep::Call(CallId(1)),
                LiveStep::Call(CallId(2)),
                LiveStep::Call(CallId(3)),
                LiveStep::RevokedUnderSaturation(CallId(3)),
                LiveStep::GateReleased { held_applies: 1 },
                LiveStep::Fault(faults[0]),
                LiveStep::Call(CallId(4)),
                LiveStep::Fault(faults[1]),
                LiveStep::Fault(faults[2]),
                LiveStep::WarmRoute(RouteWarmth::Warm),
                LiveStep::Call(CallId(5)),
            ],
            vec![
                increment(1, CallerOutcome::Uncertain),
                increment(2, CallerOutcome::Uncertain),
                increment(3, CallerOutcome::Denied),
                increment(4, UNREACHABLE),
                increment(5, CallerOutcome::Completed(2)),
            ],
        );
        transcript.timeline = vec![host_applied(1, 1, 1), host_applied(5, 1, 2)];
        transcript.refusals = vec![saturated(2)];
        transcript
    }

    #[test]
    fn live_judge_rejects_a_c03_revocation_outside_the_saturated_wait() {
        let plan = c03_plan();
        assert_case_evidence_rejected(
            &plan,
            &live_c03_transcript(&plan),
            &[
                defect(
                    |tx| {
                        replace_step(
                            tx,
                            LiveStep::GateReleased { held_applies: 1 },
                            LiveStep::GateStalled,
                        );
                    },
                    "the saturated host counter applied no held call before its gate was released",
                ),
                defect(
                    |tx| {
                        let revoked = LiveStep::RevokedUnderSaturation(CallId(3));
                        let index = step_position(tx, revoked);
                        live_iso_mut(tx).schedule.remove(index);
                    },
                    "live C-03 schedule records no RevokedUnderSaturation call",
                ),
                defect(
                    |tx| {
                        let released = LiveStep::GateReleased { held_applies: 1 };
                        let index = step_position(tx, released);
                        live_iso_mut(tx).schedule.remove(index);
                        let call = step_position(tx, LiveStep::Call(CallId(3)));
                        live_iso_mut(tx).schedule.insert(call, released);
                    },
                    "C-03 revoked CallId(3) did not overlap a saturated wait: the next gate release applied None held calls",
                ),
                defect(
                    |tx| {
                        replace_step(
                            tx,
                            LiveStep::GateReleased { held_applies: 1 },
                            LiveStep::GateReleased { held_applies: 0 },
                        );
                    },
                    "C-03 revoked CallId(3) did not overlap a saturated wait: the next gate release applied Some(0) held calls",
                ),
                defect(
                    |tx| {
                        let index = step_position(tx, LiveStep::Call(CallId(3)));
                        let schedule = &mut live_iso_mut(tx).schedule;
                        let call = schedule.remove(index);
                        schedule.insert(index + 2, call);
                    },
                    "C-03 revoked CallId(3) is not recorded directly after its call",
                ),
                defect(
                    |tx| tx.attempts[2].outcome = CallerOutcome::Uncertain,
                    "C-03 revoked CallId(3) during saturated wait must settle Denied, got Some(Uncertain)",
                ),
                defect(
                    |tx| {
                        replace_step(
                            tx,
                            LiveStep::RevokedUnderSaturation(CallId(3)),
                            LiveStep::RevokedUnderSaturation(CallId(9)),
                        );
                    },
                    "C-03 revoked CallId(9) is not recorded directly after its call",
                ),
            ],
        );
    }

    fn durable(call: u32, outcome: CallerOutcome) -> Attempt {
        Attempt {
            method: CampaignMethod::DurableIncrement(1),
            ..increment(call, outcome)
        }
    }

    fn c05_plan() -> FaultPlan {
        FaultPlan::new(vec![
            placed(0, Fault::SimultaneousRestart(caller_host())),
            placed(1, Fault::Restart(Peer::Host)),
            placed(2, Fault::Partition(caller_host())),
            placed(3, Fault::Heal(caller_host())),
            placed(4, Fault::Cut(host_to_caller())),
            placed(HEAL_ALL_STEP.0, Fault::HealAll),
        ])
        .expect("valid C-05 plan")
    }

    /// Call 1 commits directly before the pair restart, applies afterwards and stays uncertain.
    /// Call 3 commits under the partition and applies after the heal. Call 5 applies under the
    /// `Host -> Caller` cut and is acknowledged and confirmed only after `HealAll`. Call 7 is the recovery probe.
    fn live_c05_transcript(plan: &FaultPlan) -> CampaignTranscript {
        let faults = for_live(plan).faults;
        let applied = |call| LiveStep::DurableApplied(CallId(call));
        let acknowledged = |call| LiveStep::DurableAcknowledged(CallId(call));
        let confirmed = |call| LiveStep::DurableConfirmed(CallId(call));
        let mut transcript = live_baseline(
            CampaignCase::CrashBetweenCommitAndRelay,
            plan,
            &[
                started(Peer::Caller, 2, 4_242),
                started(Peer::Host, 2, 4_243),
                started(Peer::Host, 3, 4_244),
            ],
            vec![
                LiveStep::Call(CallId(1)),
                LiveStep::Fault(faults[0]),
                applied(1),
                acknowledged(1),
                LiveStep::Fault(faults[1]),
                LiveStep::Call(CallId(2)),
                applied(2),
                acknowledged(2),
                confirmed(2),
                LiveStep::Fault(faults[2]),
                LiveStep::Call(CallId(3)),
                LiveStep::Fault(faults[3]),
                LiveStep::Call(CallId(4)),
                applied(3),
                applied(4),
                acknowledged(3),
                acknowledged(4),
                confirmed(3),
                confirmed(4),
                LiveStep::Fault(faults[4]),
                LiveStep::Call(CallId(5)),
                applied(5),
                LiveStep::Fault(faults[5]),
                LiveStep::WarmRoute(RouteWarmth::Warm),
                LiveStep::DiscoveryRepublished,
                LiveStep::Call(CallId(6)),
                applied(6),
                acknowledged(5),
                acknowledged(6),
                confirmed(5),
                confirmed(6),
                LiveStep::Call(CallId(7)),
                applied(7),
                acknowledged(7),
                confirmed(7),
            ],
            vec![
                durable(1, CallerOutcome::Uncertain),
                durable(2, CallerOutcome::Completed(2)),
                durable(3, CallerOutcome::Completed(3)),
                durable(4, CallerOutcome::Completed(4)),
                durable(5, CallerOutcome::Completed(5)),
                durable(6, CallerOutcome::Completed(6)),
                durable(7, CallerOutcome::Completed(7)),
            ],
        );
        transcript.timeline = (1..=7)
            .map(|call| host_applied(call, if call == 1 { 2 } else { 3 }, u64::from(call)))
            .collect();
        transcript.durable_after_recovery = (1..=6).map(CallId).collect();
        live_iso_mut(&mut transcript).durable =
            Some(Box::new(DurableEvidence::Relay(RelayBacklog {
                drains: vec![DrainedOutbox {
                    remaining: 0,
                    quarantined: 0,
                    dead_lettered: 0,
                    fenced: 0,
                }],
                open_after_heal: Vec::new(),
            })));
        transcript
    }

    fn relay_backlog_mut(transcript: &mut CampaignTranscript) -> &mut RelayBacklog {
        let Some(DurableEvidence::Relay(backlog)) = live_iso_mut(transcript).durable.as_deref_mut()
        else {
            panic!("expected C-05 relay evidence");
        };
        backlog
    }

    fn move_step(transcript: &mut CampaignTranscript, moved: LiveStep, after: LiveStep) {
        let from = step_position(transcript, moved);
        live_iso_mut(transcript).schedule.remove(from);
        let to = step_position(transcript, after);
        live_iso_mut(transcript).schedule.insert(to + 1, moved);
    }

    fn remove_step(transcript: &mut CampaignTranscript, removed: LiveStep) {
        let index = step_position(transcript, removed);
        live_iso_mut(transcript).schedule.remove(index);
    }

    const C05_FAULTS: InjectedDefect = InjectedDefect {
        inject: |_| {},
        law: CampaignLaw::FaultsExercised,
        detail: "",
    };

    /// `judge` accepts the live C-05 baseline, then rejects each edit with its law and detail.
    fn assert_c05_defects_rejected(defects: &[InjectedDefect]) {
        let plan = c05_plan();
        assert_case_evidence_rejected(&plan, &live_c05_transcript(&plan), defects);
    }

    #[test]
    fn live_judge_rejects_c05_outbox_steps_that_cross_a_cut_or_break_their_order() {
        let faults = C05_FAULTS;
        assert_c05_defects_rejected(&[
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DurableApplied(CallId(3)),
                        LiveStep::Call(CallId(3)),
                    );
                },
                detail: "DurableApplied(CallId(3)) crossed the cut link Caller -> Host",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DurableConfirmed(CallId(5)),
                        LiveStep::DurableApplied(CallId(5)),
                    );
                },
                detail: "DurableConfirmed(CallId(5)) crossed an active router cut (Reply)",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    remove_step(tx, LiveStep::DurableAcknowledged(CallId(2)));
                    move_step(
                        tx,
                        LiveStep::DurableApplied(CallId(2)),
                        LiveStep::DurableConfirmed(CallId(2)),
                    );
                },
                detail: "DurableConfirmed(CallId(2)) precedes its DurableApplied",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::Call(CallId(2)),
                        LiveStep::DurableConfirmed(CallId(2)),
                    );
                },
                detail: "DurableApplied(CallId(2)) precedes the Call that commits it",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    let index = step_position(tx, LiveStep::DurableApplied(CallId(2)));
                    live_iso_mut(tx)
                        .schedule
                        .insert(index, LiveStep::DurableApplied(CallId(2)));
                },
                law: CampaignLaw::AtMostOnceApply,
                detail: "schedule records DurableApplied(CallId(2)) twice",
            },
            InjectedDefect {
                inject: |tx| tx.attempts[1].method = CampaignMethod::Increment(1),
                detail: "DurableApplied(CallId(2)) names a call that commits no C-05 outbox intent",
                ..faults
            },
        ]);
    }

    #[test]
    fn live_judge_rejects_c05_outbox_calls_that_settle_wrongly_or_outlive_their_crash() {
        // A call left open across a host-only restart may still be confirmed afterwards.
        let plan = c05_plan();
        let mut across_host_restart = live_c05_transcript(&plan);
        move_step(
            &mut across_host_restart,
            LiveStep::Call(CallId(2)),
            LiveStep::DurableApplied(CallId(1)),
        );
        assert_eq!(judge(&plan, EXPECTED_LIVE, &across_host_restart), Ok(()));
        let faults = C05_FAULTS;
        assert_c05_defects_rejected(&[
            InjectedDefect {
                inject: |tx| {
                    tx.attempts[0].outcome = CallerOutcome::Completed(1);
                    let index = step_position(tx, LiveStep::DurableApplied(CallId(6)));
                    live_iso_mut(tx)
                        .schedule
                        .insert(index + 1, LiveStep::DurableConfirmed(CallId(1)));
                },
                law: CampaignLaw::UncertainIsHonest,
                detail: "DurableConfirmed(CallId(1)) confirms a call that its crashed caller left unconfirmed",
            },
            InjectedDefect {
                inject: |tx| tx.attempts[1].outcome = CallerOutcome::Denied,
                detail: "C-05 outbox CallId(2) settled Denied or was refused by its target; an outbox commit settles Completed or Uncertain",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    tx.refusals.push(Refusal {
                        call: CallId(2),
                        observer: Peer::Host,
                        kind: HostRefusal::StaleEpoch,
                    });
                },
                detail: "C-05 outbox CallId(2) settled Completed(2) or was refused by its target; an outbox commit settles Completed or Uncertain",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    remove_step(tx, LiveStep::DurableApplied(CallId(1)));
                    remove_step(tx, LiveStep::DurableAcknowledged(CallId(1)));
                },
                detail: "C-05 outbox calls {CallId(1), CallId(2), CallId(3), CallId(4), CallId(5), CallId(6), CallId(7)} applied, but the schedule records DurableApplied for {CallId(2), CallId(3), CallId(4), CallId(5), CallId(6), CallId(7)}",
                ..faults
            },
            InjectedDefect {
                inject: |tx| remove_step(tx, LiveStep::DurableConfirmed(CallId(6))),
                detail: "C-05 outbox calls {CallId(2), CallId(3), CallId(4), CallId(5), CallId(6), CallId(7)} completed, but the schedule records DurableConfirmed for {CallId(2), CallId(3), CallId(4), CallId(5), CallId(7)}",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    let fault = live_iso_mut(tx).schedule[1];
                    move_step(tx, LiveStep::Call(CallId(1)), fault);
                },
                law: CampaignLaw::UncertainIsHonest,
                detail: "live C-05 never crashed the caller between an outbox commit and its apply",
            },
        ]);
    }

    #[test]
    fn live_judge_rejects_c05_acknowledgements_out_of_order_or_across_a_cut() {
        let faults = C05_FAULTS;
        assert_c05_defects_rejected(&[
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DurableAcknowledged(CallId(5)),
                        LiveStep::DurableApplied(CallId(5)),
                    );
                },
                detail: "DurableAcknowledged(CallId(5)) crossed an active router cut (Reply)",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DurableApplied(CallId(2)),
                        LiveStep::DurableAcknowledged(CallId(2)),
                    );
                },
                detail: "DurableAcknowledged(CallId(2)) precedes its DurableApplied",
                ..faults
            },
            InjectedDefect {
                inject: |tx| {
                    let index = step_position(tx, LiveStep::DurableAcknowledged(CallId(2)));
                    live_iso_mut(tx)
                        .schedule
                        .insert(index, LiveStep::DurableAcknowledged(CallId(2)));
                },
                detail: "schedule records DurableAcknowledged(CallId(2)) twice",
                ..faults
            },
            InjectedDefect {
                inject: |tx| remove_step(tx, LiveStep::DurableAcknowledged(CallId(2))),
                detail: "DurableConfirmed(CallId(2)) precedes its DurableAcknowledged",
                ..faults
            },
        ]);
    }

    /// Call 2 commits before call 1, so it is open but not adjacent when the caller crashes.
    #[test]
    fn live_judge_rejects_a_confirmation_of_a_non_adjacent_call_after_its_caller_crashed() {
        assert_c05_defects_rejected(&[InjectedDefect {
            inject: |tx| {
                remove_step(tx, LiveStep::Call(CallId(2)));
                live_iso_mut(tx)
                    .schedule
                    .insert(0, LiveStep::Call(CallId(2)));
            },
            law: CampaignLaw::UncertainIsHonest,
            detail: "DurableConfirmed(CallId(2)) confirms a call that its crashed caller left unconfirmed",
        }]);
    }

    #[test]
    fn live_judge_rejects_a_c05_recovery_without_a_republished_outbox() {
        let unrecorded = InjectedDefect {
            inject: |_| {},
            law: CampaignLaw::RecoversAfterHeal,
            detail: "live C-05 records no DiscoveryRepublished between HealAll and recovery_probe",
        };
        assert_c05_defects_rejected(&[
            InjectedDefect {
                inject: |tx| remove_step(tx, LiveStep::DiscoveryRepublished),
                ..unrecorded
            },
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DiscoveryRepublished,
                        LiveStep::Call(CallId(5)),
                    );
                },
                ..unrecorded
            },
            InjectedDefect {
                inject: |tx| {
                    move_step(
                        tx,
                        LiveStep::DiscoveryRepublished,
                        LiveStep::Call(CallId(7)),
                    );
                },
                ..unrecorded
            },
        ]);
    }

    #[test]
    fn live_judge_rejects_c05_relay_evidence_that_is_broken_or_missing() {
        let survives = InjectedDefect {
            inject: |_| {},
            law: CampaignLaw::AcknowledgedSurvivesRestart,
            detail: "",
        };
        assert_c05_defects_rejected(&[
            InjectedDefect {
                inject: |tx| relay_backlog_mut(tx).drains[0].remaining = 1,
                detail: "C-05 left an outbox backlog: Some(DrainedOutbox { remaining: 1, quarantined: 0, dead_lettered: 0, fenced: 0 })",
                ..survives
            },
            InjectedDefect {
                inject: |tx| relay_backlog_mut(tx).open_after_heal.push(CallId(5)),
                law: CampaignLaw::RecoversAfterHeal,
                detail: "C-05 calls [CallId(5)] did not settle after the heal",
            },
            // Call 1 stays uncertain, so no confirmation needs its acknowledgement.
            InjectedDefect {
                inject: |tx| remove_step(tx, LiveStep::DurableAcknowledged(CallId(1))),
                law: CampaignLaw::FaultsExercised,
                detail: "C-05 left no backlog, but the schedule records no DurableAcknowledged(CallId(1))",
            },
            // The caller never learned the fate of call 1, so no other law misses its commit.
            InjectedDefect {
                inject: |tx| tx.durable_after_recovery.retain(|call| *call != CallId(1)),
                detail: "C-05 committed {CallId(1), CallId(2), CallId(3), CallId(4), CallId(5), CallId(6)} but the recipient recovered {CallId(2), CallId(3), CallId(4), CallId(5), CallId(6)}",
                ..survives
            },
            InjectedDefect {
                inject: |tx| live_iso_mut(tx).durable = None,
                law: CampaignLaw::FaultsExercised,
                detail: "the live transcript carries the wrong durable evidence: None",
            },
        ]);
    }

    #[test]
    fn live_judge_rejects_durable_evidence_of_another_case() {
        let c05 = c05_plan();
        let relay = live_iso_mut(&mut live_c05_transcript(&c05)).durable.clone();
        let c03 = c03_plan();
        let mut with_relay = live_c03_transcript(&c03);
        live_iso_mut(&mut with_relay).durable = relay;
        let mut with_quarantine = live_c05_transcript(&c05);
        live_iso_mut(&mut with_quarantine).durable = Some(Box::new(DurableEvidence::Quarantine(
            QuarantineEvidence::default(),
        )));

        for (plan, transcript) in [(c03, with_relay), (c05, with_quarantine)] {
            let violation = judge(&plan, EXPECTED_LIVE, &transcript)
                .expect_err("evidence of another case must be rejected");
            assert_eq!(violation.law, CampaignLaw::FaultsExercised);
        }
    }

    /// The crash evidence needs a caller-crashing fault directly after the commit, an apply
    /// after that fault and an `Uncertain` outcome; each missing conjunct alone rejects it.
    #[test]
    fn live_crashed_commit_needs_a_caller_crash_a_later_apply_and_an_uncertain_outcome() {
        let plan = c05_plan();
        let baseline = live_c05_transcript(&plan);
        let accepted: [fn(&mut CampaignTranscript); 2] = [
            |_| {},
            |tx| {
                live_iso_mut(tx).schedule[1] =
                    LiveStep::Fault(placed(0, Fault::Restart(Peer::Caller)));
            },
        ];
        let rejected: [fn(&mut CampaignTranscript); 3] = [
            |tx| {
                live_iso_mut(tx).schedule[1] =
                    LiveStep::Fault(placed(0, Fault::Restart(Peer::Host)));
            },
            |tx| tx.attempts[0].outcome = CallerOutcome::Completed(1),
            |tx| remove_step(tx, LiveStep::DurableApplied(CallId(1))),
        ];
        let edits = accepted
            .into_iter()
            .map(|inject| (inject, true))
            .chain(rejected.into_iter().map(|inject| (inject, false)));
        for (inject, accepted) in edits {
            let mut edited = baseline.clone();
            inject(&mut edited);
            let attempts = build_attempt_map(&edited).expect("unique call ids");
            let Substrate::SeparateOsBinaries(iso) = &edited.substrate else {
                panic!("expected live substrate");
            };
            let verdict = check_live_crashed_commit(edited.seed, &attempts, iso);
            assert_eq!(verdict.is_ok(), accepted, "{verdict:?}");
        }
    }

    #[test]
    fn live_judge_rejects_a_signed_denial_that_crossed_a_cut() {
        let plan = c03_plan();
        for (link, reach) in [
            (Fault::Partition(caller_host()), "Request"),
            (Fault::Cut(host_to_caller()), "Reply"),
        ] {
            let mut faults = plan.faults().to_vec();
            faults[1].fault = link;
            let cut_plan = FaultPlan::new(faults).expect("valid C-03 plan");
            let mut crossed = live_c03_transcript(&cut_plan);
            crossed.attempts[3].outcome = CallerOutcome::Denied;
            // Only C-05 commits an outbox intent, so a durable call elsewhere still crosses.
            for method in [
                crossed.attempts[3].method,
                CampaignMethod::DurableIncrement(1),
            ] {
                crossed.attempts[3].method = method;
                // The plan without a partition would also miss a required fault, so judge
                // isolation directly for both directions.
                let Substrate::SeparateOsBinaries(iso) = &crossed.substrate else {
                    panic!("expected live substrate");
                };
                let violation = check_live_cut_isolation(&crossed, iso)
                    .expect_err("a denial signed by the host cannot cross a cut");
                assert_eq!(violation.law, CampaignLaw::FaultsExercised);
                assert_eq!(
                    violation.detail,
                    format!("CallId(4) to Host crossed an active router cut ({reach}): Denied")
                );
            }
        }
    }

    const CLEAN_SHUTDOWN: LiveStep = LiveStep::HostShutdown(HostShutdown {
        unread_count: 1,
        retirement: HostRetirement::Clean,
    });

    #[test]
    fn live_judge_rejects_a_c04_shutdown_without_pending_calls() {
        let plan = FaultPlan::new(vec![
            placed(0, Fault::Restart(Peer::Host)),
            placed(1, Fault::Partition(caller_host())),
            placed(2, Fault::Cut(host_to_caller())),
            placed(3, Fault::SimultaneousRestart(caller_host())),
            placed(4, Fault::DuplicateNext),
            placed(HEAL_ALL_STEP.0, Fault::HealAll),
        ])
        .expect("valid C-04 plan");
        let faults = for_live(&plan).faults;
        let mut baseline = live_baseline(
            CampaignCase::ShutdownDuringPendingRemoteAndDurable,
            &plan,
            &[
                started(Peer::Host, 2, 43_003),
                started(Peer::Caller, 2, 43_004),
                started(Peer::Host, 3, 43_005),
            ],
            vec![
                LiveStep::Call(CallId(1)),
                LiveStep::Call(CallId(2)),
                CLEAN_SHUTDOWN,
                LiveStep::Fault(faults[0]),
                LiveStep::Fault(faults[1]),
                LiveStep::Call(CallId(3)),
                LiveStep::Fault(faults[2]),
                LiveStep::Fault(faults[3]),
                LiveStep::Fault(faults[4]),
                LiveStep::WarmRoute(RouteWarmth::Warm),
                LiveStep::Call(CallId(4)),
            ],
            vec![
                increment(1, CallerOutcome::Uncertain),
                increment(2, CallerOutcome::Uncertain),
                increment(3, UNREACHABLE),
                increment(4, CallerOutcome::Completed(1)),
            ],
        );
        baseline.timeline = vec![host_applied(1, 1, 1), host_applied(4, 3, 1)];
        baseline.refusals = vec![saturated(2)];
        assert_case_evidence_rejected(
            &plan,
            &baseline,
            &[
                defect(
                    |tx| live_iso_mut(tx).schedule.insert(0, LiveStep::GateStalled),
                    "the saturated host counter applied no held call before its gate was released",
                ),
                defect(
                    |tx| {
                        let index = step_position(tx, CLEAN_SHUTDOWN);
                        live_iso_mut(tx).schedule.remove(index);
                    },
                    "C-04 live schedule records no graceful host shutdown",
                ),
                defect(
                    |tx| {
                        replace_step(
                            tx,
                            CLEAN_SHUTDOWN,
                            LiveStep::HostShutdown(HostShutdown {
                                unread_count: 0,
                                retirement: HostRetirement::Clean,
                            }),
                        );
                    },
                    "C-04 host shutdown retired with zero unread calls",
                ),
                defect(
                    |tx| {
                        replace_step(
                            tx,
                            CLEAN_SHUTDOWN,
                            LiveStep::HostShutdown(HostShutdown {
                                unread_count: 1,
                                retirement: HostRetirement::Unproven,
                            }),
                        );
                    },
                    "C-04 host shutdown did not prove a clean retirement",
                ),
            ],
        );
    }

    fn schema_probe(call: u32, requested: u64, advertised: u64) -> LiveStep {
        let version = |raw| NonZeroU64::new(raw).expect("nonzero schema version");
        LiveStep::SchemaProbe(SchemaProbe {
            call: CallId(call),
            requested: version(requested),
            advertised: version(advertised),
        })
    }

    #[test]
    fn live_judge_rejects_a_c08_run_that_never_rolled_its_schema() {
        let plan = FaultPlan::new(vec![
            placed(0, Fault::Partition(caller_host())),
            placed(1, Fault::Cut(host_to_caller())),
            placed(2, Fault::Restart(Peer::Host)),
            placed(3, delay_one_second()),
            placed(HEAL_ALL_STEP.0, Fault::HealAll),
        ])
        .expect("valid C-08 plan");
        let faults = for_live(&plan).faults;
        let mut baseline = live_baseline(
            CampaignCase::RollingVersionSkew,
            &plan,
            &[started(Peer::Host, 2, 43_003)],
            vec![
                LiveStep::Call(CallId(1)),
                schema_probe(1, 2, 1),
                LiveStep::Call(CallId(2)),
                schema_probe(2, 1, 1),
                LiveStep::Fault(faults[0]),
                LiveStep::Call(CallId(3)),
                LiveStep::Fault(faults[1]),
                LiveStep::Fault(faults[2]),
                LiveStep::Fault(faults[3]),
                LiveStep::WarmRoute(RouteWarmth::Warm),
                LiveStep::Call(CallId(4)),
                schema_probe(4, 1, 2),
                LiveStep::Call(CallId(5)),
                schema_probe(5, 2, 2),
                LiveStep::Call(CallId(6)),
            ],
            vec![
                increment(1, INCOMPATIBLE),
                increment(2, CallerOutcome::Completed(1)),
                increment(3, UNREACHABLE),
                increment(4, INCOMPATIBLE),
                increment(5, CallerOutcome::Completed(1)),
                increment(6, CallerOutcome::Completed(2)),
            ],
        );
        baseline.timeline = vec![
            host_applied(2, 1, 1),
            host_applied(5, 2, 1),
            host_applied(6, 2, 2),
        ];
        assert_case_evidence_rejected(
            &plan,
            &baseline,
            &[
                defect(
                    |tx| {
                        let index = step_position(tx, schema_probe(5, 2, 2));
                        live_iso_mut(tx).schedule.swap(index, index + 1);
                    },
                    "C-08 SchemaProbe { call: CallId(5), requested: 2, advertised: 2 } does not directly follow its call",
                ),
                defect(
                    |tx| {
                        replace_step(tx, schema_probe(1, 2, 1), schema_probe(1, 1, 2));
                    },
                    "C-08 SchemaProbe { call: CallId(2), requested: 1, advertised: 1 } advertises an older schema than before",
                ),
                defect(
                    |tx| tx.attempts[0].outcome = UNREACHABLE,
                    "C-08 skewed SchemaProbe { call: CallId(1), requested: 2, advertised: 1 } must refuse Incompatible, got Some(RefusedPreSend(Unreachable))",
                ),
                defect(
                    |tx| {
                        tx.attempts[1].outcome = CallerOutcome::Uncertain;
                    },
                    "C-08 matched SchemaProbe { call: CallId(2), requested: 1, advertised: 1 } must complete, got Some(Uncertain)",
                ),
                defect(
                    |tx| {
                        let index = step_position(tx, schema_probe(4, 1, 2));
                        live_iso_mut(tx).schedule.remove(index);
                    },
                    "C-08 live schedule must exercise both skew directions, got {Greater}",
                ),
                defect(
                    |tx| {
                        let index = step_position(tx, schema_probe(5, 2, 2));
                        live_iso_mut(tx).schedule.remove(index);
                    },
                    "C-08 live schedule completed no matched probe at a newer schema after HealAll: [(3, 1)]",
                ),
                defect(
                    |tx| {
                        let index = step_position(tx, schema_probe(2, 1, 1));
                        live_iso_mut(tx).schedule.remove(index);
                    },
                    "C-08 live schedule completed no matched probe at a newer schema after HealAll: [(12, 2)]",
                ),
            ],
        );
    }

    #[test]
    fn live_judge_rejects_cut_schedules_without_isolation_evidence() {
        let plan = minimal_c10_plan();
        let live = for_live(&plan);

        let mut no_cut_calls = valid_c10_live_transcript(&plan);
        let mut after_heal: Vec<LiveStep> =
            live.faults.iter().copied().map(LiveStep::Fault).collect();
        after_heal.extend([CallId(2), CallId(1), CallId(3)].map(LiveStep::Call));
        live_iso_mut(&mut no_cut_calls).schedule = after_heal;
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &no_cut_calls)
                .expect_err("must reject cuts exercised with zero calls under a cut")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut crossed_cut = valid_c10_live_transcript(&plan);
        let mut forged_under_cut: Vec<LiveStep> =
            live.faults.iter().copied().map(LiveStep::Fault).collect();
        forged_under_cut.insert(1, LiveStep::Call(CallId(1)));
        forged_under_cut.extend([CallId(2), CallId(3)].map(LiveStep::Call));
        live_iso_mut(&mut crossed_cut).schedule = forged_under_cut;
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &crossed_cut)
                .expect_err("must reject a host refusal for a request sent across a cut")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut unscheduled_probe = valid_c10_live_transcript(&plan);
        live_iso_mut(&mut unscheduled_probe)
            .schedule
            .retain(|step| *step != LiveStep::Call(CallId(3)));
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &unscheduled_probe)
                .expect_err("must reject a schedule that omits the recovery probe")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut shared_zid = valid_c10_live_transcript(&plan);
        let iso = live_iso_mut(&mut shared_zid);
        iso.identities[1].zids = iso.identities[0].zids.clone();
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &shared_zid)
                .expect_err("must reject one ZenohId reported by two peers")
                .law,
            CampaignLaw::FaultsExercised
        );
    }

    #[test]
    fn law_rejects_fake_or_spoofed_substrate() {
        let plan = minimal_c10_plan();
        let mut shared_pid = valid_c10_live_transcript(&plan);
        let Substrate::SeparateOsBinaries(iso) = &mut shared_pid.substrate else {
            panic!("expected live substrate");
        };
        iso.generations[2].pid = ORCHESTRATOR_PID;
        let err = judge(&plan, EXPECTED_LIVE, &shared_pid).expect_err("must reject shared PID");
        assert_eq!(err.law, CampaignLaw::SubstrateGenuine);

        // Live caller expecting Live must reject a transcript claiming DeterministicSim.
        let p01 = minimal_c01_plan();
        let sim_tx = valid_c01_sim_transcript(&p01);
        let err2 = judge(&p01, EXPECTED_LIVE, &sim_tx)
            .expect_err("must reject DeterministicSim when Live is expected");
        assert_eq!(err2.law, CampaignLaw::SubstrateGenuine);

        // Missing active peer in OsIsolation must be rejected.
        let mut missing_peer = valid_c10_live_transcript(&plan);
        let Substrate::SeparateOsBinaries(iso2) = &mut missing_peer.substrate else {
            panic!("expected live substrate");
        };
        iso2.generations.retain(|entry| entry.peer != Peer::Caller);
        let err3 = judge(&plan, EXPECTED_LIVE, &missing_peer)
            .expect_err("must reject OsIsolation missing active peer");
        assert_eq!(err3.law, CampaignLaw::SubstrateGenuine);
    }

    #[test]
    fn law_rejects_recovery_probe_drift_read_mutation_and_post_probe_effects() {
        let plan = minimal_c06_plan();
        let mut drift = valid_c06_sim_transcript(&plan);
        drift.recovery_probe.outcome = CallerOutcome::Completed(99);
        drift.timeline[0].kind = TimelineEventKind::EffectApplied(AppliedEffect {
            call: CallId(2),
            writer: Peer::Host,
            session: 2,
            epoch: 0,
            value: 99,
        });
        let err = judge(&plan, ExpectedSubstrate::Sim, &drift).expect_err("must reject sum drift");
        assert_eq!(err.law, CampaignLaw::RecoversAfterHeal);

        // Read-only attempt producing an EffectApplied must be rejected.
        let mut read_mutated = valid_c06_sim_transcript(&plan);
        read_mutated.attempts.push(Attempt {
            call: CallId(3),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Read,
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Completed(0),
        });
        read_mutated.timeline.insert(
            0,
            TimelineEvent {
                barrier: Barrier(0),
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: CallId(3),
                    writer: Peer::Host,
                    session: 2,
                    epoch: 0,
                    value: 0,
                }),
            },
        );
        let err2 = judge(&plan, ExpectedSubstrate::Sim, &read_mutated)
            .expect_err("must reject EffectApplied on Read");
        assert_eq!(err2.law, CampaignLaw::RecoversAfterHeal);

        // EffectApplied after recovery_probe must be rejected.
        let mut post_probe = valid_c06_sim_transcript(&plan);
        post_probe.attempts.push(Attempt {
            call: CallId(4),
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::Increment(1),
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Uncertain,
        });
        post_probe.timeline.push(TimelineEvent {
            barrier: Barrier(2),
            kind: TimelineEventKind::EffectApplied(AppliedEffect {
                call: CallId(4),
                writer: Peer::Host,
                session: 2,
                epoch: 0,
                value: 5,
            }),
        });
        let err3 = judge(&plan, ExpectedSubstrate::Sim, &post_probe)
            .expect_err("must reject EffectApplied after recovery_probe");
        assert_eq!(err3.law, CampaignLaw::RecoversAfterHeal);
    }

    #[test]
    fn remote_call_projection_is_total_across_all_refusals() {
        #[derive(Debug, thiserror::Error)]
        #[error("stub provider error")]
        struct StubProviderError;

        assert_eq!(
            classify_remote_call::<StubProviderError>(Ok(7)),
            CallerOutcome::Completed(7)
        );
        assert_eq!(
            classify_remote_call(Err(RemoteCallError::Protection(StubProviderError))),
            CallerOutcome::RefusedPreSend(PreSendRefusal::Protection)
        );
        assert_eq!(
            classify_remote_call::<StubProviderError>(Err(RemoteCallError::Denied(
                AuthorizationDenial::Forbidden
            ))),
            CallerOutcome::Denied
        );
        assert_eq!(
            classify_remote_call::<StubProviderError>(Err(RemoteCallError::Uncertain(
                RemoteUncertainty::NoReply
            ))),
            CallerOutcome::Uncertain
        );

        let encode_err = serde_json::from_str::<u64>("bad").expect_err("invalid json");
        let refusals = [
            (RemoteRefusal::Assurance, PreSendRefusal::Assurance),
            (RemoteRefusal::Unreachable, PreSendRefusal::Unreachable),
            (
                RemoteRefusal::Transport(Box::new(StubProviderError)),
                PreSendRefusal::Transport,
            ),
            (
                RemoteRefusal::Sequence(SequenceExhausted),
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::Encode(encode_err),
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::Envelope(EnvelopeError::Version { found: 99 }),
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::WireLimits(json::Error::Nesting),
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::Key(key::Error::EmptySegment),
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::Name {
                    field: "actor",
                    cause: IdentityNameError::Empty,
                },
                PreSendRefusal::WireOrEnvelope,
            ),
            (
                RemoteRefusal::Forwarding(ForwardingRefusal::PolicyDenied),
                PreSendRefusal::Forwarding,
            ),
            (
                RemoteRefusal::Incompatible(CompatibilityRefusal::ProtocolNotAdvertised),
                PreSendRefusal::Incompatible,
            ),
            (RemoteRefusal::RedirectLoop, PreSendRefusal::Redirect),
            (
                RemoteRefusal::RedirectLimitExceeded,
                PreSendRefusal::Redirect,
            ),
            (
                RemoteRefusal::RedirectDenied(AuthorizationRefusal::Hosting),
                PreSendRefusal::Redirect,
            ),
            (
                RemoteRefusal::Query(QueryRefusal::CommandRequiresExactEpoch),
                PreSendRefusal::QueryPolicy,
            ),
            (RemoteRefusal::QueryCapacity, PreSendRefusal::Capacity),
            (
                RemoteRefusal::ResponderGrant(ResponderGrantRefusal::UnauthorizedHost),
                PreSendRefusal::ResponderGrant,
            ),
        ];
        for (refusal, expected) in refusals {
            assert_eq!(PreSendRefusal::from(&refusal), expected);
            assert_eq!(
                classify_remote_call::<StubProviderError>(Err(RemoteCallError::Refused(refusal))),
                CallerOutcome::RefusedPreSend(expected)
            );
        }
    }

    #[test]
    fn responder_grant_refusal_projection_is_total() {
        let grant_refusals = [
            (
                ResponderGrantRefusal::GrantExpired,
                HostRefusal::GrantExpired,
            ),
            (
                ResponderGrantRefusal::EvidenceExpired,
                HostRefusal::GrantExpired,
            ),
            (
                ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::Exact(OwnershipEpoch::new(
                        NonZeroU64::new(1).expect("nonzero"),
                    )),
                    offered: OwnershipEpoch::new(NonZeroU64::new(2).expect("nonzero")),
                },
                HostRefusal::StaleEpoch,
            ),
            (
                ResponderGrantRefusal::StaleControllerRevision,
                HostRefusal::StaleEpoch,
            ),
            (
                ResponderGrantRefusal::UnauthorizedHost,
                HostRefusal::NoGrant,
            ),
            (ResponderGrantRefusal::MissingEpoch, HostRefusal::NoGrant),
            (ResponderGrantRefusal::WrongResponder, HostRefusal::NoGrant),
        ];
        for (refusal, expected) in grant_refusals {
            assert_eq!(HostRefusal::from(&refusal), expected);
        }
    }

    #[test]
    fn substrate_and_generation_guards_reject_inverted_defects() {
        let plan = minimal_c10_plan();
        // Live transcript rejected when Sim is expected.
        let live_tx = valid_c10_live_transcript(&plan);
        assert_eq!(
            judge(&plan, ExpectedSubstrate::Sim, &live_tx)
                .expect_err("must reject Live transcript under Sim")
                .law,
            CampaignLaw::SubstrateGenuine
        );

        // Generation 0 rejected.
        let mut zero_gen = valid_c10_live_transcript(&plan);
        let Substrate::SeparateOsBinaries(iso) = &mut zero_gen.substrate else {
            panic!("expected live substrate");
        };
        iso.generations[0].generation = 0;
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &zero_gen)
                .expect_err("must reject generation 0")
                .law,
            CampaignLaw::SubstrateGenuine
        );

        // First generation != 1 rejected.
        let mut starts_at_two = valid_c10_live_transcript(&plan);
        let Substrate::SeparateOsBinaries(iso2) = &mut starts_at_two.substrate else {
            panic!("expected live substrate");
        };
        iso2.generations[0].generation = 2;
        assert_eq!(
            judge(&plan, EXPECTED_LIVE, &starts_at_two)
                .expect_err("must reject first generation != 1")
                .law,
            CampaignLaw::SubstrateGenuine
        );
    }

    #[test]
    fn fault_evidence_guards_reject_zero_counts_inactive_peers_and_router_collisions() {
        let p01 = minimal_c01_plan();
        let mut zero_links = valid_c01_sim_transcript(&p01);
        zero_links.exercised_plan[0].evidence = FaultEvidence::SimLinkToggled { links: 0 };
        assert_eq!(
            judge(&p01, ExpectedSubstrate::Sim, &zero_links)
                .expect_err("must reject links: 0")
                .law,
            CampaignLaw::FaultsExercised
        );

        let mut zero_packets = valid_c01_sim_transcript(&p01);
        zero_packets.exercised_plan[4].evidence = FaultEvidence::SimPacketFault { packets: 0 };
        assert_eq!(
            judge(&p01, ExpectedSubstrate::Sim, &zero_packets)
                .expect_err("must reject packets: 0")
                .law,
            CampaignLaw::FaultsExercised
        );

        // Inactive peer in plan rejected for C-10.
        let bad_peer_pair = DistinctPair::new(Peer::Standby, Peer::Authority).expect("distinct");
        let inactive_plan = FaultPlan::new(vec![
            PlacedFault {
                at: SkeletonStep(0),
                fault: Fault::Partition(bad_peer_pair),
            },
            PlacedFault {
                at: HEAL_ALL_STEP,
                fault: Fault::HealAll,
            },
        ])
        .expect("valid plan");
        let mut inactive_tx = valid_c10_live_transcript(&minimal_c10_plan());
        inactive_tx.sim_only_skipped.clear();
        inactive_tx.exercised_plan =
            live_evidence(inactive_plan.faults(), &[started(Peer::Host, 2, 43_003)]);
        assert_eq!(
            judge(&inactive_plan, EXPECTED_LIVE, &inactive_tx)
                .expect_err("must reject inactive peer in fault plan")
                .law,
            CampaignLaw::FaultsExercised
        );

        // Router PID colliding with a peer PID rejected.
        let p10 = minimal_c10_plan();
        let mut router_collides = valid_c10_live_transcript(&p10);
        if let FaultEvidence::RouterRespawned { router_pid, .. } =
            &mut router_collides.exercised_plan[0].evidence
        {
            *router_pid = 43_001;
        }
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &router_collides)
                .expect_err("must reject router PID colliding with peer PID")
                .law,
            CampaignLaw::FaultsExercised
        );

        // Pairwise Partition on 4-peer C-01 with RouterPolicy::Open rejected. Every Host call
        // in the C-01 fixture applied or completed, so none can sit under a Caller cut and the
        // baseline fails the end-of-schedule check; the policy check runs during the walk, so
        // the Open policy must fail first, with its own violation.
        let baseline = judge(&p01, EXPECTED_LIVE, &live_c01_transcript(&p01))
            .expect_err("C-01 fixture issues no call under a cut");
        assert_eq!(
            baseline.detail,
            "2 link faults ran, but no call was issued under a router cut"
        );
        let mut live_c01 = live_c01_transcript(&p01);
        let FaultEvidence::RouterRespawned { policy, .. } =
            &mut live_c01.exercised_plan[0].evidence
        else {
            panic!("C-01 Partition is router evidence");
        };
        *policy = RouterPolicy::Open;
        let open = judge(&p01, EXPECTED_LIVE, &live_c01)
            .expect_err("must reject Open router policy for 4-peer Partition");
        assert_eq!(open.law, CampaignLaw::FaultsExercised);
        let mut expected_model =
            LinkStateModel::connected(active_peers(CampaignCase::CommitThenCrashDuringRelocation));
        expected_model.apply(live_c01.exercised_plan[0].planned.fault);
        let expected_edges = expected_acl_edges(&expected_model);
        assert_eq!(
            open.detail,
            format!(
                "router policy after {:?} enforces {{}}, but the replayed plan cuts {expected_edges:?}",
                live_c01.exercised_plan[0].planned
            )
        );
    }

    #[test]
    fn origin_writer_observer_and_durable_guards_reject_inverted_defects() {
        let p10 = minimal_c10_plan();
        // Forged call settling as Denied must be rejected.
        let mut forged_denied = valid_c10_live_transcript(&p10);
        forged_denied.attempts[0].outcome = CallerOutcome::Denied;
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &forged_denied)
                .expect_err("must reject ForgedIdentity settling as Denied")
                .law,
            CampaignLaw::ForgedNeverApplied
        );

        // Unverified refusal with observer != attempt.target rejected.
        let mut wrong_observer = valid_c10_live_transcript(&p10);
        wrong_observer.refusals[0].observer = Peer::Caller;
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &wrong_observer)
                .expect_err("must reject Unverified observer mismatch")
                .law,
            CampaignLaw::ForgedNeverApplied
        );

        // Missing AbsentActor on C-10 rejected.
        let mut no_absent = valid_c10_live_transcript(&p10);
        no_absent.attempts[1].origin = AttemptOrigin::Authorized;
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &no_absent)
                .expect_err("must reject C-10 with zero AbsentActor attempts")
                .law,
            CampaignLaw::ForgedNeverApplied
        );

        // Missing ForgedIdentity on C-10 rejected.
        let mut no_forged = valid_c10_live_transcript(&p10);
        no_forged.attempts.remove(0);
        no_forged.refusals.clear();
        live_iso_mut(&mut no_forged)
            .schedule
            .retain(|step| *step != LiveStep::Call(CallId(1)));
        assert_eq!(
            judge(&p10, EXPECTED_LIVE, &no_forged)
                .expect_err("must reject C-10 with zero ForgedIdentity attempts")
                .law,
            CampaignLaw::ForgedNeverApplied
        );

        let p01 = minimal_c01_plan();
        // Refusal observer != attempt target rejected.
        let mut bad_refusal_obs = valid_c01_sim_transcript(&p01);
        bad_refusal_obs.refusals[0].observer = Peer::Host;
        assert_eq!(
            judge(&p01, ExpectedSubstrate::Sim, &bad_refusal_obs)
                .expect_err("must reject refusal observer != target")
                .law,
            CampaignLaw::CaseRefusalsTyped
        );

        // Unknown CallId in durable_after_recovery rejected.
        let mut unknown_durable = valid_c01_sim_transcript(&p01);
        unknown_durable.durable_after_recovery.push(CallId(777));
        assert_eq!(
            judge(&p01, ExpectedSubstrate::Sim, &unknown_durable)
                .expect_err("must reject unknown durable_after_recovery CallId")
                .law,
            CampaignLaw::AcknowledgedSurvivesRestart
        );

        // Non-durable CallId in durable_after_recovery rejected.
        let mut non_durable = valid_c01_sim_transcript(&p01);
        non_durable.attempts.push(Attempt {
            call: CallId(88),
            target: Peer::Standby,
            expected_epoch: ExpectedEpochSpec::Exact(2),
            method: CampaignMethod::Read,
            origin: AttemptOrigin::Authorized,
            outcome: CallerOutcome::Completed(10),
        });
        non_durable.durable_after_recovery.push(CallId(88));
        assert_eq!(
            judge(&p01, ExpectedSubstrate::Sim, &non_durable)
                .expect_err("must reject non-durable CallId in durable_after_recovery")
                .law,
            CampaignLaw::AcknowledgedSurvivesRestart
        );

        // Completed effect writer != attempt target rejected.
        let mut wrong_writer = valid_c06_sim_transcript(&minimal_c06_plan());
        wrong_writer.timeline[0].kind = TimelineEventKind::EffectApplied(AppliedEffect {
            call: CallId(2),
            writer: Peer::Caller,
            session: 2,
            epoch: 0,
            value: 4,
        });
        assert_eq!(
            judge(&minimal_c06_plan(), ExpectedSubstrate::Sim, &wrong_writer)
                .expect_err("must reject effect writer != attempt target")
                .law,
            CampaignLaw::CompletedImpliesAppliedOnce
        );
    }
}
