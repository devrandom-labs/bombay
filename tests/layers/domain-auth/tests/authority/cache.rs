use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use bombay_domain_auth::{
    AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput, AdvertisementVersion,
    AdvertisementWithdrawal, AuthorityTime, CacheContext, CacheLimits, CacheRecord,
    CachedVerification, DelegationChain, DelegationLimits, DeploymentId, DiscoveryEpoch,
    EvidenceClaims, ForwardingSupport, NodeAdvertisement, NodeAdvertisementInput, ProofEvidence,
    RequestBinding, VerificationCache, VerificationEpoch, VerificationKey,
};

use super::{TWO, grants, limits, request};

const EPOCH: VerificationEpoch = VerificationEpoch(7);

fn cache(deployment: &DeploymentId, delegation: DelegationLimits) -> VerificationCache {
    VerificationCache::new(
        deployment.clone(),
        CacheLimits {
            entries: TWO,
            protected_bytes: TWO,
            proof_bytes: TWO,
            delegation,
        },
        NonZeroU64::new(3).expect("valid fixture value"),
        NonZeroU64::new(2).expect("valid fixture value"),
    )
}

fn key(protected: &[u8], proof: &[u8]) -> VerificationKey {
    VerificationKey {
        protected: Arc::from(protected),
        proof: Arc::from(proof),
    }
}

fn context(deployment: &DeploymentId, now: u64) -> CacheContext<'_> {
    CacheContext {
        deployment,
        now: AuthorityTime(now),
        epoch: EPOCH,
    }
}

fn claims(binding: &RequestBinding, expires_at: u64) -> EvidenceClaims {
    EvidenceClaims {
        epoch: EPOCH,
        expires_at: AuthorityTime(expires_at),
        proof: ProofEvidence::Request {
            binding: binding.clone(),
            delegation: DelegationChain::new(grants(binding), limits())
                .expect("valid fixture value"),
        },
    }
}

#[test]
fn positive_cache_borrows_claims_for_the_exact_pair_deployment_and_epoch() {
    let request = request();
    let local = context(&request.deployment, 10);
    let mut cache = cache(local.deployment, limits());
    let claims = Arc::new(claims(&request, 30));
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::clone(&claims)),
        EPOCH,
        local,
    );
    let earlier = CacheContext {
        now: AuthorityTime(12),
        ..local
    };
    assert!(
        matches!(cache.lookup(b"Aa", b"01", earlier), Some(CachedVerification::Verified(hit)) if Arc::ptr_eq(hit, &claims))
    );

    assert!(cache.lookup(b"BB", b"01", earlier).is_none());
    assert!(cache.lookup(b"Aa", b"00", earlier).is_none());
    let other = DeploymentId::try_from(Box::from("other")).expect("valid fixture value");
    assert!(
        cache
            .lookup(
                b"Aa",
                b"01",
                CacheContext {
                    deployment: &other,
                    ..earlier
                }
            )
            .is_none()
    );
    assert!(
        cache
            .lookup(
                b"Aa",
                b"01",
                CacheContext {
                    epoch: VerificationEpoch(8),
                    ..earlier
                }
            )
            .is_none()
    );
    for now in [13, 14] {
        assert!(
            cache
                .lookup(b"Aa", b"01", context(local.deployment, now))
                .is_none()
        );
    }
}

#[test]
fn earlier_claim_expiry_and_saturating_ttls_are_exclusive() {
    let request = request();
    let mut cache = cache(&request.deployment, limits());
    let now = |tick| context(&request.deployment, tick);
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::new(claims(&request, 11))),
        EPOCH,
        now(10),
    );
    assert!(matches!(
        cache.lookup(b"Aa", b"01", now(10)),
        Some(CachedVerification::Verified(_))
    ));
    assert!(cache.lookup(b"Aa", b"01", now(11)).is_none());

    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::new(claims(&request, u64::MAX))),
        EPOCH,
        now(u64::MAX - 1),
    );
    assert!(matches!(
        cache.lookup(b"Aa", b"01", now(u64::MAX - 1)),
        Some(CachedVerification::Verified(_))
    ));
    assert!(cache.lookup(b"Aa", b"01", now(u64::MAX)).is_none());
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Invalid,
        EPOCH,
        now(u64::MAX - 1),
    );
    assert!(matches!(
        cache.lookup(b"Aa", b"01", now(u64::MAX - 1)),
        Some(CachedVerification::Invalid)
    ));
    assert!(cache.lookup(b"Aa", b"01", now(u64::MAX)).is_none());
}

#[test]
fn definitive_invalid_is_cached_briefly_only_for_this_pair_and_deployment() {
    let request = request();
    let mut cache = cache(&request.deployment, limits());
    let local = |tick| context(&request.deployment, tick);
    let other = DeploymentId::try_from(Box::from("other")).expect("valid fixture value");
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Invalid,
        EPOCH,
        context(&other, 10),
    );
    assert!(cache.lookup(b"Aa", b"01", local(10)).is_none());
    cache.record(key(b"Aa", b"01"), CacheRecord::Invalid, EPOCH, local(10));
    assert!(matches!(
        cache.lookup(b"Aa", b"01", local(11)),
        Some(CachedVerification::Invalid)
    ));
    assert!(cache.lookup(b"Aa", b"01", context(&other, 11)).is_none());
    assert!(cache.lookup(b"Aa", b"00", local(11)).is_none());
    assert!(cache.lookup(b"BB", b"01", local(11)).is_none());
    assert!(cache.lookup(b"Aa", b"01", local(12)).is_none());
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::new(claims(&request, 30))),
        EPOCH,
        local(12),
    );
    assert!(matches!(
        cache.lookup(b"Aa", b"01", local(12)),
        Some(CachedVerification::Verified(_))
    ));
}

#[test]
fn recording_checks_the_observed_epoch_and_request_claims() {
    let request = request();
    let local = context(&request.deployment, 10);
    let mut cache = cache(local.deployment, limits());
    let previous = VerificationEpoch(6);
    cache.record(key(b"Aa", b"01"), CacheRecord::Invalid, previous, local);
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::new(claims(&request, 30))),
        previous,
        local,
    );
    assert!(cache.lookup(b"Aa", b"01", local).is_none());

    let mut stale = claims(&request, 30);
    stale.epoch = previous;
    let mut foreign_request = request.clone();
    foreign_request.deployment =
        DeploymentId::try_from(Box::from("other")).expect("valid fixture value");
    let foreign = claims(&foreign_request, 30);
    let expired = claims(&request, 10);
    let forward = EvidenceClaims {
        proof: ProofEvidence::Forward(request.clone()),
        ..claims(&request, 30)
    };
    let reply = EvidenceClaims {
        proof: ProofEvidence::Reply(request.clone()),
        ..claims(&request, 30)
    };
    let denial = EvidenceClaims {
        proof: ProofEvidence::Denial(request.clone()),
        ..claims(&request, 30)
    };
    let advertisement = EvidenceClaims {
        proof: ProofEvidence::NodeAdvertisement(
            NodeAdvertisement::new(
                NodeAdvertisementInput {
                    deployment: request.deployment.clone(),
                    tenant: request.scope.tenant.clone(),
                    node: request.target.node.clone(),
                    runtime: request.target.runtime.clone(),
                    version: AdvertisementVersion {
                        epoch: DiscoveryEpoch::Volatile,
                        sequence: 0,
                    },
                    wire_version: std::num::NonZeroU64::MIN,
                    route: AdvertisementRouteInput::Direct {
                        endpoints: vec![
                            AdvertisementEndpoint::try_from("bombay/v1/dep/node")
                                .expect("valid endpoint"),
                        ],
                        protocols: vec![],
                        forwarding: ForwardingSupport::Disabled,
                    },
                    ttl_millis: std::num::NonZeroU64::new(30_000).expect("positive ttl"),
                    expires_at: AuthorityTime(30),
                },
                AdvertisementLimits::standard(),
            )
            .expect("valid advertisement"),
        ),
        ..claims(&request, 30)
    };
    let withdrawal = EvidenceClaims {
        proof: ProofEvidence::AdvertisementWithdrawal(AdvertisementWithdrawal {
            deployment: request.deployment.clone(),
            tenant: request.scope.tenant.clone(),
            node: request.target.node.clone(),
            runtime: request.target.runtime.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 1,
            },
            expires_at: AuthorityTime(30),
        }),
        ..claims(&request, 30)
    };
    for invalid in [
        stale,
        foreign,
        expired,
        forward,
        reply,
        denial,
        advertisement,
        withdrawal,
    ] {
        cache.record(
            key(b"Aa", b"01"),
            CacheRecord::Verified(Arc::new(invalid)),
            EPOCH,
            local,
        );
        assert!(cache.lookup(b"Aa", b"01", local).is_none());
    }
}

#[test]
fn an_expired_claim_cannot_evict_a_current_entry() {
    let request = request();
    let local = context(&request.deployment, 10);
    let mut cache = cache(local.deployment, limits());
    for proof in [b"01", b"02"] {
        cache.record(key(b"Aa", proof), CacheRecord::Invalid, EPOCH, local);
    }
    cache.record(
        key(b"Aa", b"03"),
        CacheRecord::Verified(Arc::new(claims(&request, 10))),
        EPOCH,
        local,
    );
    assert!(cache.lookup(b"Aa", b"03", local).is_none());
    for proof in [b"01", b"02"] {
        assert!(matches!(
            cache.lookup(b"Aa", proof, local),
            Some(CachedVerification::Invalid)
        ));
    }
}

#[test]
fn oversized_entries_cannot_displace_an_exact_pair() {
    let request = request();
    let local = context(&request.deployment, 10);
    for delegation in [
        DelegationLimits {
            depth: NonZeroUsize::MIN,
            ..limits()
        },
        DelegationLimits {
            scopes_per_grant: NonZeroUsize::MIN,
            ..limits()
        },
    ] {
        let mut cache = cache(local.deployment, delegation);
        cache.record(key(b"Aa", b"01"), CacheRecord::Invalid, EPOCH, local);
        cache.record(key(b"ab", b"00"), CacheRecord::Invalid, EPOCH, local);
        cache.record(
            key(b"Aa", b"01"),
            CacheRecord::Verified(Arc::new(claims(&request, 30))),
            EPOCH,
            local,
        );
        assert!(matches!(
            cache.lookup(b"Aa", b"01", local),
            Some(CachedVerification::Invalid)
        ));

        for (protected, proof) in [(b"abc".as_slice(), b"01".as_slice()), (b"ab", b"012")] {
            cache.record(key(protected, proof), CacheRecord::Invalid, EPOCH, local);
            assert!(cache.lookup(protected, proof, local).is_none());
        }
        assert!(matches!(
            cache.lookup(b"Aa", b"01", local),
            Some(CachedVerification::Invalid)
        ));
        assert!(matches!(
            cache.lookup(b"ab", b"00", local),
            Some(CachedVerification::Invalid)
        ));
    }
}

#[test]
fn replacement_keeps_one_entry_and_eviction_follows_insertion_order() {
    let request = request();
    let local = context(&request.deployment, 10);
    let mut cache = cache(local.deployment, limits());
    cache.record(key(b"Aa", b"01"), CacheRecord::Invalid, EPOCH, local);
    cache.record(key(b"Aa", b"02"), CacheRecord::Invalid, EPOCH, local);
    cache.record(
        key(b"Aa", b"01"),
        CacheRecord::Verified(Arc::new(claims(&request, 30))),
        EPOCH,
        local,
    );
    assert!(matches!(
        cache.lookup(b"Aa", b"02", local),
        Some(CachedVerification::Invalid)
    ));
    cache.record(key(b"Aa", b"03"), CacheRecord::Invalid, EPOCH, local);
    assert!(cache.lookup(b"Aa", b"02", local).is_none());
    assert!(matches!(
        cache.lookup(b"Aa", b"01", local),
        Some(CachedVerification::Verified(_))
    ));
    assert!(matches!(
        cache.lookup(b"Aa", b"03", local),
        Some(CachedVerification::Invalid)
    ));
}
