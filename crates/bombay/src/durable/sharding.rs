//! Virtual shards of a store: how entities map to them and which cluster member serves each.
//!
//! Every shard of a group has a lease in the store. Its holder writes the shard's entities,
//! and every write names the lease it relies on, so a member that lost its lease without
//! noticing cannot write.

use core::fmt;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::error_cause::SharedError;
use crate::domain::placement::{LeaseTerm, LeaseTermError, MemberId, ShardId};
use crate::ports::identity::ProtocolName;

pub use layout::ShardMetaError;

pub(crate) use clerk::ShardGuard;
pub(crate) use forward::{CommandFrame, ForwardRefusal};
#[cfg_attr(
    not(feature = "remote"),
    allow(unused_imports, reason = "only a transport between nodes uses them")
)]
pub(crate) use forward::{ForwardFailure, ShardDispatch, ShardInlet};
#[cfg_attr(
    not(feature = "remote"),
    allow(
        unused_imports,
        reason = "only a node with a transport is reached by others"
    )
)]
pub(crate) use group::ReachableGroups;
pub(crate) use group::{GroupStore, JoinGroupError, JoinedGroup, ShardGroups, ShardTables};
pub(crate) use layout::{LayoutRecord, ShardLayout, SystemTable, verify_shard_meta};
pub(in crate::durable) use lease_rows::{
    HeldTerm, LeaseKeys, claim_lease, release_lease, renew_lease,
};
pub(crate) use placement::{ShardPlacement, TurnSeat};
pub(crate) use routing::{ForwardServer, ForwardTerms, ForwardedCommands, OfferedFamily};
pub(in crate::durable) use routing::{
    ForwardedRequest, ROUTED_READ, RouteStop, Routed, ShardRoute, decode_part, encode_part,
    received,
};
pub(crate) use worker::ShardWorker;

mod clerk;
mod forward;
mod group;
mod layout;
mod lease_rows;
mod placement;
mod roster;
mod routing;
mod worker;

/// How a clustered family shares its shards with the other nodes of its group.
///
/// Families of one group are placed together: an entity of one and an entity of another
/// with the same shard key are always on the same node. Every node of a group must use the
/// same configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardLeaseConfig {
    group: ProtocolName,
    term: LeaseTerm,
    patience: Duration,
    forwards: NonZeroUsize,
}

impl ShardLeaseConfig {
    const TTL: Duration = Duration::from_secs(15);
    const DRIFT_GUARD: Duration = Duration::from_secs(3);
    const PATIENCE: Duration = Duration::from_secs(5);
    const FORWARDS: NonZeroUsize = NonZeroUsize::new(256).expect("256 is not zero");

    /// Group `default`, leases of 15 seconds of which the last 3 are not used, commands
    /// that wait up to 5 seconds for a shard on its way here.
    #[must_use]
    #[allow(clippy::missing_panics_doc, reason = "both constants are valid")]
    pub fn standard() -> Self {
        Self {
            group: ProtocolName::try_from(Box::<str>::from("default"))
                .expect("the default group name is valid"),
            term: LeaseTerm::new(Self::TTL, Self::DRIFT_GUARD)
                .expect("the standard lease is longer than its guard"),
            patience: Self::PATIENCE,
            forwards: Self::FORWARDS,
        }
    }

    /// Share shards with the nodes that name the same `group` on the same store.
    #[must_use]
    pub fn in_group(mut self, group: ProtocolName) -> Self {
        self.group = group;
        self
    }

    /// Hold each shard for `ttl` at a time and stop relying on it `max_drift_guard` early.
    ///
    /// A failed node's shards move after `ttl`. The guard must exceed how far two clocks can
    /// drift apart within one lease.
    ///
    /// # Errors
    /// The lease must be a whole number of milliseconds and longer than its guard.
    pub fn lease(
        mut self,
        ttl: Duration,
        max_drift_guard: Duration,
    ) -> Result<Self, LeaseTermError> {
        self.term = LeaseTerm::new(ttl, max_drift_guard)?;
        Ok(self)
    }

    /// Let a command wait this long for a shard that is assigned to this node and not yet
    /// held by it.
    #[must_use]
    pub const fn acquisition_patience(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }

    /// Bound the commands forwarded to other nodes, and those received from them, that are
    /// in progress at once.
    #[must_use]
    pub const fn max_forwards(mut self, forwards: NonZeroUsize) -> Self {
        self.forwards = forwards;
        self
    }

    #[must_use]
    pub const fn group(&self) -> &ProtocolName {
        &self.group
    }

    pub(crate) const fn term(&self) -> LeaseTerm {
        self.term
    }

    pub(crate) const fn patience(&self) -> Duration {
        self.patience
    }

    pub(crate) const fn forwards(&self) -> NonZeroUsize {
        self.forwards
    }
}

impl Default for ShardLeaseConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// One node of a group, and where the others reach it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardOwner {
    member: MemberId,
    address: Option<MemberAddress>,
}

/// How the other nodes of a group reach a member and recognize what it sends.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct MemberAddress {
    pub(crate) endpoint: Arc<str>,
    /// Who the transport authenticates as the sender of the member's frames.
    pub(crate) sender: Arc<str>,
}

impl ShardOwner {
    #[must_use]
    pub(crate) const fn new(member: MemberId, address: Option<MemberAddress>) -> Self {
        Self { member, address }
    }

    /// This run of the node.
    #[must_use]
    pub const fn member(&self) -> MemberId {
        self.member
    }

    /// The address the node published, or `None` when it cannot be reached directly.
    #[must_use]
    pub fn endpoint(&self) -> Option<&str> {
        self.address.as_ref().map(|address| &*address.endpoint)
    }

    /// Whether the member's frames are authenticated as sent by `sender`.
    fn sends_as(&self, sender: &str) -> bool {
        self.address
            .as_ref()
            .is_some_and(|address| &*address.sender == sender)
    }
}

impl fmt::Display for ShardOwner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.endpoint() {
            Some(endpoint) => write!(formatter, "{endpoint} ({})", self.member),
            None => fmt::Display::fmt(&self.member, formatter),
        }
    }
}

/// Names the owner of a shard in an error message.
fn named(owner: Option<&ShardOwner>) -> String {
    owner.map_or_else(|| "no node".to_owned(), ToString::to_string)
}

/// Why this node does not serve an entity of a clustered family. Nothing was written.
#[derive(Clone, Debug, thiserror::Error)]
pub enum ShardRefusal {
    /// Another node serves the shard, or, without an owner, none did in time.
    #[error("shard {shard} is served by {}", named(owner.as_ref()))]
    NotOwned {
        shard: ShardId,
        owner: Option<ShardOwner>,
    },
    /// The shard moved away while the command ran.
    #[error("shard {shard} moved away while the command ran")]
    Moved { shard: ShardId },
    /// The lease window had passed, and the store did not confirm the lease.
    #[error("the lease of shard {shard} could not be confirmed: {cause}")]
    Unconfirmed {
        shard: ShardId,
        #[source]
        cause: SharedError,
    },
    #[error("the application stopped serving shard {shard}")]
    Stopped { shard: ShardId },
}
