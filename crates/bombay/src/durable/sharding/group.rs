//! The shard groups one application takes part in.

use core::num::NonZeroUsize;
use core::sync::atomic::AtomicU64;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::join_all;
use tokio::sync::{Notify, mpsc, watch};

use super::clerk::{ShardClerk, ShardRouteTable};
use super::forward::{ForwardOffer, ShardDispatch, ShardInlet};
use super::layout::ShardLayout;
use super::roster::ShardRoster;
use super::worker::{GroupSeat, GroupWiring, ShardGroupError, ShardWorker};
use super::{MemberAddress, ShardLeaseConfig, ShardOwner};
use crate::domain::durable::KeyBudget;
use crate::domain::placement::MemberId;
use crate::durable::state_table::TableRoute;
use crate::local::snapshot::Snapshot;
use crate::ports::identity::ProtocolName;

/// The served system tables of one store.
#[derive(Clone)]
pub(crate) struct ShardTables {
    pub(crate) leases: TableRoute,
    pub(crate) members: TableRoute,
    pub(crate) assigner: TableRoute,
}

/// Why a family cannot join a shard group.
#[derive(Debug, thiserror::Error)]
pub(crate) enum JoinGroupError {
    #[error("a store of an unsharded singleton has no shards to share with a cluster")]
    Unsharded,
    #[error("two families configure shard group `{}` differently", group.as_str())]
    OtherConfig { group: ProtocolName },
    #[error("no identity could be drawn for this node")]
    Identity(#[source] getrandom::Error),
    #[error(transparent)]
    Group(#[from] ShardGroupError),
}

/// A family's part of a group.
pub(crate) struct JoinedGroup {
    pub(crate) clerk: ShardClerk,
    /// Present for the first family of the group. It must run while the application does.
    pub(crate) worker: Option<ShardWorker>,
}

struct GroupMembership {
    config: ShardLeaseConfig,
    clerk: ShardClerk,
}

/// Every group this application joined on one store, keyed by name.
pub(crate) struct ShardGroups {
    address: Option<MemberAddress>,
    outbound: Option<mpsc::Sender<ShardDispatch>>,
    joined: BTreeMap<ProtocolName, GroupMembership>,
    offers: Vec<ForwardOffer>,
}

impl ShardGroups {
    /// Groups of a node that others cannot reach. It serves its shards all the same.
    pub(crate) const fn unreachable_node() -> Self {
        Self {
            address: None,
            outbound: None,
            joined: BTreeMap::new(),
            offers: Vec::new(),
        }
    }

    /// Groups of a node that others reach at `address`, and the frames it sends them.
    ///
    /// The receiver must be drained for as long as the application runs.
    #[cfg_attr(
        not(feature = "remote"),
        allow(
            dead_code,
            reason = "only a node with a transport is reached by others"
        )
    )]
    pub(crate) fn reachable_at(address: MemberAddress, capacity: NonZeroUsize) -> ReachableGroups {
        let (outbound, dispatches) = mpsc::channel(capacity.get());
        ReachableGroups {
            groups: Self {
                address: Some(address),
                outbound: Some(outbound),
                ..Self::unreachable_node()
            },
            dispatches,
        }
    }

    /// Join the group `config` names, or share the membership another family opened.
    pub(crate) fn join(
        &mut self,
        config: &ShardLeaseConfig,
        layout: ShardLayout,
        store: GroupStore,
    ) -> Result<JoinedGroup, JoinGroupError> {
        let Some(shards) = layout.count() else {
            return Err(JoinGroupError::Unsharded);
        };
        if let Some(joined) = self.joined.get(config.group()) {
            return if joined.config == *config {
                Ok(JoinedGroup {
                    clerk: joined.clerk.clone(),
                    worker: None,
                })
            } else {
                Err(JoinGroupError::OtherConfig {
                    group: config.group().clone(),
                })
            };
        }
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(JoinGroupError::Identity)?;
        let member = MemberId::from_bytes(id);
        let Snapshot { writer, reader } = Snapshot::new(ShardRouteTable {
            roster: ShardRoster::vacant(shards),
            held: BTreeMap::new(),
        });
        let (published, publications) = watch::channel(0_u64);
        let roster_reads_started = Arc::new(AtomicU64::new(0));
        let nudged = Arc::new(Notify::new());
        let GroupStore { tables, budget } = store;
        let clerk = ShardClerk {
            group: config.group().clone(),
            member,
            shards,
            patience: config.patience(),
            routes: reader,
            published: publications,
            roster_reads_started: Arc::clone(&roster_reads_started),
            leases: tables.leases.clone(),
            nudged: Arc::clone(&nudged),
            outbound: self.outbound.clone(),
        };
        let worker = ShardWorker::new(
            GroupSeat {
                owner: ShardOwner::new(member, self.address.clone()),
                group: config.group().clone(),
                term: config.term(),
                shards,
                tables,
                budget,
            },
            GroupWiring {
                routes: writer,
                published,
                roster_reads_started,
                nudged,
                outbound: self.outbound.clone(),
            },
        )?;
        self.joined.insert(
            config.group().clone(),
            GroupMembership {
                config: config.clone(),
                clerk: clerk.clone(),
            },
        );
        Ok(JoinedGroup {
            clerk,
            worker: Some(worker),
        })
    }

    /// Wait a bounded time until this node knows who serves the shards of its groups.
    pub(crate) async fn informed(&self) {
        join_all(self.joined.values().map(|joined| joined.clerk.informed())).await;
    }

    /// Let other nodes reach the commands of one family through [`Self::inlet`].
    pub(crate) fn offer(&mut self, offer: ForwardOffer) {
        self.offers.push(offer);
    }

    /// Whether no family joined a group.
    #[cfg(feature = "remote")]
    pub(crate) fn is_empty(&self) -> bool {
        self.joined.is_empty()
    }

    /// Where the frames other nodes send this one are delivered, for every group joined and
    /// every family offered so far.
    #[cfg_attr(
        not(feature = "remote"),
        allow(
            dead_code,
            reason = "only a node with a transport is reached by others"
        )
    )]
    pub(crate) fn inlet(&self) -> ShardInlet {
        ShardInlet::new(
            self.joined.values().map(|joined| &joined.clerk),
            &self.offers,
        )
    }
}

/// See [`ShardGroups::reachable_at`].
#[cfg_attr(
    not(feature = "remote"),
    allow(
        dead_code,
        reason = "only a node with a transport is reached by others"
    )
)]
pub(crate) struct ReachableGroups {
    pub(crate) groups: ShardGroups,
    pub(crate) dispatches: mpsc::Receiver<ShardDispatch>,
}

/// What a group needs of its store.
pub(crate) struct GroupStore {
    pub(crate) tables: ShardTables,
    pub(crate) budget: KeyBudget,
}
