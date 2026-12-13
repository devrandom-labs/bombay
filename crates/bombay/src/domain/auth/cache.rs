use std::collections::VecDeque;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use super::{
    AuthorityTime, DelegationLimits, DeploymentId, EvidenceClaims, ProofEvidence, VerificationEpoch,
};

/// Shared exact protected bytes and proof for an inbound request.
pub struct VerificationKey {
    pub protected: Arc<[u8]>,
    pub proof: Arc<[u8]>,
}

/// Bounds on retained entries and the main variable-size fields of each entry.
pub struct CacheLimits {
    pub entries: NonZeroUsize,
    pub protected_bytes: NonZeroUsize,
    pub proof_bytes: NonZeroUsize,
    pub delegation: DelegationLimits,
}

/// A cached verification. A verified hit still requires current authorization.
#[must_use]
pub enum CachedVerification<'a> {
    Verified(&'a Arc<EvidenceClaims>),
    Invalid,
}

/// The outcomes eligible for storage. Invalid means definitive failure of the exact pair.
pub enum CacheRecord {
    Verified(Arc<EvidenceClaims>),
    Invalid,
}

/// The independently selected deployment, provider epoch, and current time.
#[derive(Clone, Copy)]
pub struct CacheContext<'a> {
    pub deployment: &'a DeploymentId,
    pub now: AuthorityTime,
    pub epoch: VerificationEpoch,
}

/// A bounded, insertion-ordered inbound request cache for one provider and deployment.
pub struct VerificationCache {
    deployment: DeploymentId,
    limits: CacheLimits,
    positive_ttl: NonZeroU64,
    negative_ttl: NonZeroU64,
    entries: VecDeque<VerificationEntry>,
}

struct VerificationEntry {
    key: VerificationKey,
    outcome: CacheRecord,
    epoch: VerificationEpoch,
    expires_at: AuthorityTime,
}

impl VerificationKey {
    fn matches(&self, protected: &[u8], proof: &[u8]) -> bool {
        self.protected.as_ref() == protected && self.proof.as_ref() == proof
    }
}

impl VerificationCache {
    /// Create an empty cache. TTLs use the same monotonic ticks as `CacheContext`.
    #[must_use]
    pub fn new(
        deployment: DeploymentId,
        limits: CacheLimits,
        positive_ttl: NonZeroU64,
        negative_ttl: NonZeroU64,
    ) -> Self {
        Self {
            deployment,
            limits,
            positive_ttl,
            negative_ttl,
            entries: VecDeque::new(),
        }
    }

    /// Borrow a current hit matching this deployment, epoch, and both exact buffers.
    #[must_use]
    pub fn lookup(
        &self,
        protected: &[u8],
        proof: &[u8],
        context: CacheContext<'_>,
    ) -> Option<CachedVerification<'_>> {
        if *context.deployment != self.deployment {
            return None;
        }
        let entry = self.entries.iter().find(|entry| {
            entry.epoch == context.epoch
                && context.now < entry.expires_at
                && entry.key.matches(protected, proof)
        })?;
        Some(match &entry.outcome {
            CacheRecord::Verified(claims) => CachedVerification::Verified(claims),
            CacheRecord::Invalid => CachedVerification::Invalid,
        })
    }

    /// Store an eligible outcome, replacing the exact pair and evicting the oldest
    /// insertion at capacity. An in-flight verification cannot carry an old epoch forward.
    pub fn record(
        &mut self,
        key: VerificationKey,
        outcome: CacheRecord,
        started_in: VerificationEpoch,
        context: CacheContext<'_>,
    ) {
        if *context.deployment != self.deployment
            || started_in != context.epoch
            || key.protected.len() > self.limits.protected_bytes.get()
            || key.proof.len() > self.limits.proof_bytes.get()
        {
            return;
        }
        let expires_at = match &outcome {
            CacheRecord::Verified(claims) => {
                let ProofEvidence::Request {
                    binding,
                    delegation,
                } = &claims.proof
                else {
                    return;
                };
                if binding.deployment != self.deployment
                    || claims.epoch != context.epoch
                    || !delegation.within(self.limits.delegation)
                {
                    return;
                }
                claims.expires_at.min(AuthorityTime(
                    context.now.0.saturating_add(self.positive_ttl.get()),
                ))
            }
            CacheRecord::Invalid => {
                AuthorityTime(context.now.0.saturating_add(self.negative_ttl.get()))
            }
        };
        if context.now >= expires_at {
            return;
        }

        if let Some(index) = self
            .entries
            .iter()
            .position(|entry| entry.key.matches(&key.protected, &key.proof))
        {
            drop(self.entries.remove(index));
        } else if self.entries.len() == self.limits.entries.get() {
            drop(self.entries.pop_front());
        }
        self.entries.push_back(VerificationEntry {
            key,
            outcome,
            epoch: context.epoch,
            expires_at,
        });
    }
}
