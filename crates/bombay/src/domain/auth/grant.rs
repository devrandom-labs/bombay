use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use super::{
    AuthorityTime, AuthorizationRefusal, DeploymentId, GrantId, HostedActor, PrincipalAid,
    RequestBinding, RequestScope,
};

/// A controller's grant to one exact actor host within a deployment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostingGrant {
    pub deployment: DeploymentId,
    pub target: HostedActor,
    pub controller_revision: u64,
    pub expires_at: AuthorityTime,
}

impl HostingGrant {
    /// Check the target's current hosting authority at the supplied time.
    ///
    /// # Errors
    /// Returns the hosting, expiry, or stale refusal that prevents authorization.
    pub fn authorize(
        &self,
        request: &RequestBinding,
        controller: &IssuerAuthority,
        now: AuthorityTime,
    ) -> Result<(), AuthorizationRefusal> {
        if self.deployment != request.deployment
            || self.target.actor != request.scope.actor
            || self.target.placement != request.target
        {
            return Err(AuthorizationRefusal::Hosting);
        }
        if now >= self.expires_at {
            return Err(AuthorizationRefusal::Expired);
        }
        match controller {
            IssuerAuthority::Active { revision } if *revision == self.controller_revision => Ok(()),
            IssuerAuthority::Active { .. } => Err(AuthorizationRefusal::Stale),
            IssuerAuthority::Revoked => Err(AuthorizationRefusal::Hosting),
        }
    }
}

/// The authority named by a signed delegation.
#[derive(Debug, Eq, PartialEq)]
pub enum GrantParent {
    Root,
    Delegated(GrantId),
}

/// A signed grant verified by the provider, before current authority is checked.
#[derive(Debug, Eq, PartialEq)]
pub struct DelegationGrant {
    pub id: GrantId,
    pub deployment: DeploymentId,
    pub parent: GrantParent,
    pub issuer: PrincipalAid,
    pub subject: PrincipalAid,
    pub issuer_revision: u64,
    pub expires_at: AuthorityTime,
    pub scopes: BTreeSet<RequestScope>,
}

/// A nonempty delegation whose signed links can only narrow authority.
#[derive(Debug, Eq, PartialEq)]
pub struct DelegationChain {
    grants: Box<[DelegationGrant]>,
}

/// Upper bounds on retained delegation, set by the receiving deployment.
#[derive(Clone, Copy, Debug)]
pub struct DelegationLimits {
    pub depth: NonZeroUsize,
    pub scopes_per_grant: NonZeroUsize,
}

/// The number of signed grants the configured root permits.
#[derive(Clone, Copy, Debug)]
pub enum DelegationDepth {
    Exactly(NonZeroUsize),
    UpTo(NonZeroUsize),
}

/// The independently configured source of authority for a deployment and actor.
#[derive(Debug)]
pub struct DelegationRoot {
    pub deployment: DeploymentId,
    pub issuer: PrincipalAid,
    pub expires_at: AuthorityTime,
    pub depth: DelegationDepth,
    pub scopes: BTreeSet<RequestScope>,
}

/// Current authority for one principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IssuerAuthority {
    Active { revision: u64 },
    Revoked,
}

/// An independently supplied authority view for one authorization decision.
#[derive(Clone, Copy, Debug)]
pub struct GrantAuthority<'a> {
    pub root: &'a DelegationRoot,
    pub issuers: &'a BTreeMap<PrincipalAid, IssuerAuthority>,
    pub now: AuthorityTime,
}

/// Why a delegation cannot authorize a request.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrantRefusal {
    Empty,
    TooDeep,
    ScopeLimit,
    Link,
    Cycle,
    ScopeExpanded,
    ExpiryExpanded,
    WrongDeployment,
    WrongDepth,
    UnknownIssuer,
    Revoked,
    Stale,
    Expired,
    WrongCaller,
    WrongOperation,
}

impl DelegationChain {
    /// Consume an ordered, root-first list of verified grants and check its links and bounds.
    ///
    /// # Errors
    /// Rejects an empty, oversized, cyclic, disconnected, or authority-expanding chain.
    pub fn new(
        grants: Vec<DelegationGrant>,
        limits: DelegationLimits,
    ) -> Result<Self, GrantRefusal> {
        let Some(first) = grants.first() else {
            return Err(GrantRefusal::Empty);
        };
        if grants.len() > limits.depth.get() {
            return Err(GrantRefusal::TooDeep);
        }
        if first.parent != GrantParent::Root {
            return Err(GrantRefusal::Link);
        }

        let mut ids = BTreeSet::new();
        let mut principals = BTreeSet::from([&first.issuer]);
        for grant in &grants {
            if grant.deployment != first.deployment {
                return Err(GrantRefusal::WrongDeployment);
            }
            if grant.scopes.len() > limits.scopes_per_grant.get() {
                return Err(GrantRefusal::ScopeLimit);
            }
            let new_id = ids.insert(&grant.id);
            let new_subject = principals.insert(&grant.subject);
            if !new_id || !new_subject {
                return Err(GrantRefusal::Cycle);
            }
        }

        for (parent, grant) in grants.iter().zip(grants.iter().skip(1)) {
            match &grant.parent {
                GrantParent::Delegated(id)
                    if *id == parent.id && grant.issuer == parent.subject => {}
                _ => return Err(GrantRefusal::Link),
            }
            grant.attenuates(&parent.scopes, parent.expires_at)?;
        }
        // Discard spare caller capacity so a short chain cannot retain a large allocation.
        Ok(Self {
            grants: grants.into_boxed_slice(),
        })
    }

    /// Check the validated chain against the exact request and the live authority view.
    ///
    /// # Errors
    /// Returns the specific root, binding, or live authority refusal.
    pub fn authorize(
        &self,
        request: &RequestBinding,
        authority: GrantAuthority<'_>,
    ) -> Result<(), GrantRefusal> {
        let root = authority.root;
        let first = &self.grants[0];
        let leaf = &self.grants[self.grants.len() - 1];
        if root.deployment != request.deployment || root.deployment != first.deployment {
            return Err(GrantRefusal::WrongDeployment);
        }
        match root.depth {
            DelegationDepth::Exactly(depth) if self.grants.len() != depth.get() => {
                return Err(GrantRefusal::WrongDepth);
            }
            DelegationDepth::UpTo(depth) if self.grants.len() > depth.get() => {
                return Err(GrantRefusal::WrongDepth);
            }
            DelegationDepth::Exactly(_) | DelegationDepth::UpTo(_) => {}
        }
        if first.issuer != root.issuer
            || leaf.issuer != request.grant_issuer
            || leaf.issuer_revision != request.authority_revision
        {
            return Err(GrantRefusal::Link);
        }
        if leaf.subject != request.caller.principal {
            return Err(GrantRefusal::WrongCaller);
        }
        first.attenuates(&root.scopes, root.expires_at)?;

        if !leaf.scopes.contains(&request.scope) {
            return Err(GrantRefusal::WrongOperation);
        }
        for grant in &self.grants {
            grant.authorize_issuer(authority)?;
        }
        Ok(())
    }

    /// Borrow the ordered, root-first verified delegation grants in this chain.
    #[must_use]
    pub fn grants(&self) -> &[DelegationGrant] {
        &self.grants
    }

    pub(super) fn within(&self, limits: DelegationLimits) -> bool {
        self.grants.len() <= limits.depth.get()
            && self
                .grants
                .iter()
                .all(|grant| grant.scopes.len() <= limits.scopes_per_grant.get())
    }
}

impl DelegationGrant {
    fn attenuates(
        &self,
        scopes: &BTreeSet<RequestScope>,
        expires_at: AuthorityTime,
    ) -> Result<(), GrantRefusal> {
        if !self.scopes.is_subset(scopes) {
            return Err(GrantRefusal::ScopeExpanded);
        }
        if self.expires_at > expires_at {
            return Err(GrantRefusal::ExpiryExpanded);
        }
        Ok(())
    }

    fn authorize_issuer(&self, authority: GrantAuthority<'_>) -> Result<(), GrantRefusal> {
        match authority.issuers.get(&self.issuer) {
            None => return Err(GrantRefusal::UnknownIssuer),
            Some(IssuerAuthority::Revoked) => return Err(GrantRefusal::Revoked),
            Some(IssuerAuthority::Active { revision }) if *revision != self.issuer_revision => {
                return Err(GrantRefusal::Stale);
            }
            Some(IssuerAuthority::Active { .. }) => {}
        }
        if authority.now >= self.expires_at {
            return Err(GrantRefusal::Expired);
        }
        Ok(())
    }
}
