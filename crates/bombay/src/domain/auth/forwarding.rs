use core::fmt;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use super::{NodeAid, RequestBinding, RuntimeSessionId};

/// One authenticated forwarding gateway in a request's provenance path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingHop {
    /// The gateway node's canonical KERI identifier.
    pub gateway: NodeAid,
    /// The gateway's live runtime session identifier.
    pub runtime: RuntimeSessionId,
}

/// Upper bound on retained forwarding hops, set by the receiving deployment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardingLimits {
    /// Maximum number of intermediate forwarding gateways permitted.
    pub max_hops: NonZeroUsize,
}

impl ForwardingLimits {
    /// Standard two-hop forwarding limit: one gateway between caller and target (`C -> G -> T`).
    #[must_use]
    pub const fn two_hop() -> Self {
        Self {
            max_hops: NonZeroUsize::MIN,
        }
    }
}

impl Default for ForwardingLimits {
    fn default() -> Self {
        Self::two_hop()
    }
}

/// Why forwarding provenance cannot be constructed or accepted.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ForwardingRefusal {
    /// Forwarded provenance must name at least one gateway hop.
    Empty,
    /// The hop path exceeds the configured maximum forwarding depth.
    TooDeep,
    /// A gateway AID or runtime appears more than once in the forwarding path.
    Cycle,
    /// The original caller principal or runtime cannot also appear as a forwarding gateway.
    CallerAsGateway,
    /// The target host node or runtime cannot also appear as a forwarding gateway.
    TargetAsGateway,
    /// The receiving gateway does not match the expected forwarding hop.
    UnexpectedGateway,
    /// Deployment policy refused forwarding for this caller, target, or gateway.
    PolicyDenied,
}

impl fmt::Display for ForwardingRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::Empty => "forwarding provenance must name at least one gateway hop",
            Self::TooDeep => "forwarding provenance exceeds the maximum hop limit",
            Self::Cycle => "forwarding provenance repeats a gateway node or runtime",
            Self::CallerAsGateway => "the caller cannot act as a forwarding gateway",
            Self::TargetAsGateway => "the target host cannot act as a forwarding gateway",
            Self::UnexpectedGateway => "the receiving gateway does not match the forwarding hop",
            Self::PolicyDenied => "forwarding policy denied the request",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ForwardingRefusal {}

/// Validated, nonempty, cycle-free forwarding provenance naming the gateway hop(s)
/// carrying an original caller's request to its target host.
///
/// Private storage enforces invariants at construction. Gateway provenance never
/// substitutes for [`RequestBinding::caller`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingProvenance {
    hops: Box<[ForwardingHop]>,
}

impl ForwardingProvenance {
    /// Construct validated provenance from caller-facing to target-facing hop order.
    ///
    /// Rejects empty paths, depths above `limits.max_hops`, and duplicate gateway AIDs
    /// or duplicate gateway runtime session identifiers.
    ///
    /// # Errors
    /// Returns [`ForwardingRefusal::Empty`], [`ForwardingRefusal::TooDeep`], or
    /// [`ForwardingRefusal::Cycle`].
    pub fn new(
        hops: Vec<ForwardingHop>,
        limits: ForwardingLimits,
    ) -> Result<Self, ForwardingRefusal> {
        if hops.is_empty() {
            return Err(ForwardingRefusal::Empty);
        }
        if hops.len() > limits.max_hops.get() {
            return Err(ForwardingRefusal::TooDeep);
        }
        let mut gateways = BTreeSet::new();
        let mut runtimes = BTreeSet::new();
        for hop in &hops {
            if !gateways.insert(&hop.gateway) || !runtimes.insert(&hop.runtime) {
                return Err(ForwardingRefusal::Cycle);
            }
        }
        Ok(Self {
            hops: hops.into_boxed_slice(),
        })
    }

    /// Infallible convenience constructor for the canonical single-gateway two-hop path (`C -> G -> T`).
    #[must_use]
    pub fn single_hop(gateway: NodeAid, runtime: RuntimeSessionId) -> Self {
        Self {
            hops: Box::new([ForwardingHop { gateway, runtime }]),
        }
    }

    /// Borrow all validated hops in caller-to-target order.
    #[must_use]
    pub fn hops(&self) -> &[ForwardingHop] {
        &self.hops
    }

    /// Borrow the caller-facing gateway hop.
    #[must_use]
    pub fn first_hop(&self) -> &ForwardingHop {
        &self.hops[0]
    }

    /// Borrow the target-facing gateway hop whose `ProofPurpose::Forward` attestation the target verifies.
    #[must_use]
    pub fn last_hop(&self) -> &ForwardingHop {
        &self.hops[self.hops.len() - 1]
    }

    /// Validate hop depth and distinctness against `request.caller` and `request.target`.
    ///
    /// # Errors
    /// Returns [`ForwardingRefusal::TooDeep`], [`ForwardingRefusal::CallerAsGateway`],
    /// or [`ForwardingRefusal::TargetAsGateway`].
    #[must_use = "handle the forwarding validation decision"]
    pub fn validate_for_request(
        &self,
        request: &RequestBinding,
        limits: ForwardingLimits,
    ) -> Result<(), ForwardingRefusal> {
        if self.hops.len() > limits.max_hops.get() {
            return Err(ForwardingRefusal::TooDeep);
        }
        for hop in &self.hops {
            if hop.gateway.as_ref() == request.caller.principal.as_ref()
                || hop.runtime == request.caller.runtime
            {
                return Err(ForwardingRefusal::CallerAsGateway);
            }
            if hop.gateway == request.target.node || hop.runtime == request.target.runtime {
                return Err(ForwardingRefusal::TargetAsGateway);
            }
        }
        Ok(())
    }

    /// Two-hop (`C -> G -> T`) gateway validation before verifying or relaying.
    ///
    /// # Errors
    /// Returns [`ForwardingRefusal::TooDeep`], [`ForwardingRefusal::CallerAsGateway`],
    /// [`ForwardingRefusal::TargetAsGateway`], or [`ForwardingRefusal::UnexpectedGateway`].
    #[must_use = "handle the gateway forwarding decision"]
    pub fn validate_two_hop_gateway(
        &self,
        current: &ForwardingHop,
        request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        self.validate_for_request(request, ForwardingLimits::two_hop())?;
        if self.first_hop() != current {
            return Err(ForwardingRefusal::UnexpectedGateway);
        }
        Ok(())
    }

    /// Two-hop (`C -> G -> T`) target validation.
    ///
    /// Returns the sole gateway hop whose `ProofPurpose::Forward` attestation the target must verify.
    ///
    /// # Errors
    /// Returns [`ForwardingRefusal::TooDeep`], [`ForwardingRefusal::CallerAsGateway`],
    /// or [`ForwardingRefusal::TargetAsGateway`].
    #[must_use = "handle the target forwarding decision"]
    pub fn validate_two_hop_target(
        &self,
        request: &RequestBinding,
    ) -> Result<&ForwardingHop, ForwardingRefusal> {
        self.validate_for_request(request, ForwardingLimits::two_hop())?;
        Ok(self.last_hop())
    }
}
