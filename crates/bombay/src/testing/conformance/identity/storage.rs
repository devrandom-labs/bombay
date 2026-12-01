use super::{IdentityConformanceError, IdentityTranscript, suite::Case};
use crate::domain::auth::{
    AuthorityTime, CacheContext, CacheLimits, CacheRecord, CachedVerification, DelegationLimits,
    DeploymentId, EvidenceClaims, PayloadMatch, ReplayRefusal, ReplayWindow, RequestSequence,
    RuntimeSessionId, VerificationCache, VerificationEpoch, VerificationKey,
    compare_protected_bytes,
};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

pub(super) fn cache<Setup, Proof, Policy>(
    transcript: &IdentityTranscript,
    proof: &[u8],
    claims: &Arc<EvidenceClaims>,
) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
    let deployment = &transcript.binding.deployment;
    let request = &transcript.request;
    let case = Case("ID-09");
    let epoch = claims.epoch;
    let expires = claims.expires_at;
    let key = VerificationKey {
        protected: Arc::from(request.as_ref()),
        proof: Arc::from(proof),
    };
    let capacity = NonZeroUsize::new(2).expect("valid conformance capacity");
    let limits = CacheLimits {
        entries: capacity,
        protected_bytes: NonZeroUsize::new(request.len()).unwrap_or(NonZeroUsize::MIN),
        proof_bytes: NonZeroUsize::new(proof.len()).unwrap_or(NonZeroUsize::MIN),
        delegation: DelegationLimits {
            depth: NonZeroUsize::MAX,
            scopes_per_grant: NonZeroUsize::MAX,
        },
    };
    let mut cache = VerificationCache::new(
        deployment.clone(),
        limits,
        NonZeroU64::new(3).expect("valid positive TTL"),
        NonZeroU64::MIN,
    );
    let fresh = CacheContext {
        deployment,
        now: AuthorityTime(expires.0.saturating_sub(1)),
        epoch,
    };
    cache.record(key, CacheRecord::Verified(Arc::clone(claims)), epoch, fresh);
    case.require(
        matches!(cache.lookup(request, proof, fresh), Some(CachedVerification::Verified(hit)) if Arc::ptr_eq(hit, claims)),
        "the exact cached verified evidence",
        "miss or different evidence",
    )?;
    let wrong_epoch = CacheContext {
        epoch: VerificationEpoch(epoch.0 ^ 1),
        ..fresh
    };
    let at_deadline = CacheContext {
        now: expires,
        ..fresh
    };
    let mut changed_request = request.to_vec();
    changed_request.push(0);
    let mut changed_proof = proof.to_vec();
    changed_proof.push(0);
    for (lookup_request, lookup_proof, context) in [
        (request.as_ref(), proof, wrong_epoch),
        (request.as_ref(), proof, at_deadline),
        (changed_request.as_slice(), proof, fresh),
        (request.as_ref(), changed_proof.as_slice(), fresh),
    ] {
        case.require(
            cache
                .lookup(lookup_request, lookup_proof, context)
                .is_none(),
            "a cache miss",
            "a cache hit",
        )?;
    }

    let case = Case("ID-10");
    let other = if deployment.as_str() == "fixture-other" {
        "fixture-alternate"
    } else {
        "fixture-other"
    };
    let other_deployment = DeploymentId::try_from(Box::from(other)).expect("valid test deployment");
    let other = CacheContext {
        deployment: &other_deployment,
        ..fresh
    };
    let invalid = VerificationKey {
        protected: Arc::from(request.as_ref()),
        proof: Arc::from(proof),
    };
    cache.record(invalid, CacheRecord::Invalid, epoch, fresh);
    case.require(
        matches!(
            cache.lookup(request, proof, fresh),
            Some(CachedVerification::Invalid)
        ),
        "the exact cached Invalid decision",
        "miss or verified evidence",
    )?;
    for context in [other, wrong_epoch, at_deadline] {
        case.require(
            cache.lookup(request, proof, context).is_none(),
            "a negative-cache miss",
            "a negative-cache hit",
        )?;
    }
    Ok(())
}

pub(super) fn replay<Setup, Proof, Policy>(
    original: &IdentityTranscript,
    fresh: &IdentityTranscript,
) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
    let case = Case("ID-11");
    let caller = &original.binding.caller;
    let new_caller = &fresh.binding.caller;
    case.require(
        caller.runtime != new_caller.runtime,
        "a different caller runtime",
        "the original caller runtime",
    )?;
    let mut sequences = RequestSequence::default();
    let first = sequences.issue();
    let second = sequences.issue();
    case.require(
        first == Ok(0) && second == Ok(1),
        "successive sender sequences",
        "out-of-order sender sequences",
    )?;
    let mut replay = ReplayWindow::new(NonZeroUsize::new(2).expect("valid conformance capacity"));
    for (session, sequence, expected) in [
        (caller, 0, Ok(())),
        (caller, 64, Ok(())),
        (caller, 1, Ok(())),
        (caller, 1, Err(ReplayRefusal::Replayed)),
        (caller, 0, Err(ReplayRefusal::TooOld)),
        (caller, u64::MAX, Err(ReplayRefusal::Exhausted)),
        (new_caller, 1, Ok(())),
        (caller, 1, Err(ReplayRefusal::Replayed)),
    ] {
        let actual = replay.reserve(session, sequence);
        case.require(
            actual == expected,
            "the selected replay disposition",
            "a different replay disposition",
        )?;
    }
    let mut another = caller.clone();
    another.runtime = [
        "fixture-replay-other",
        "fixture-replay-spare",
        "fixture-replay-third",
    ]
    .into_iter()
    .map(|label| RuntimeSessionId::try_from(Box::from(label)).expect("valid test runtime"))
    .find(|runtime| *runtime != caller.runtime && *runtime != new_caller.runtime)
    .expect("one runtime differs from both sessions");
    let exhausted = replay.reserve(&another, 1);
    case.require(
        exhausted == Err(ReplayRefusal::SessionCapacity),
        "session capacity refusal",
        "a different replay disposition",
    )?;
    let mut conflicting = original.request.to_vec();
    conflicting.push(0);
    case.require(
        compare_protected_bytes(&original.request, &original.request)
            == PayloadMatch::IdenticalBytes
            && compare_protected_bytes(&original.request, &conflicting)
                == PayloadMatch::ConflictingBytes,
        "exact original bytes and changed bytes distinguished",
        "a different original-byte comparison",
    )
}
