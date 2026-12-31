//! Which cluster member serves which shard, and how a shard moves between two.
//!
//! A shard moves in two steps: it is handed off, which tells its owner to stop, and becomes
//! active at the new owner once the old one let go of its lease or is gone.

use core::fmt;
use std::collections::{BTreeMap, BTreeSet};

use super::shard_hash::{ShardCount, ShardId};

/// One run of one node. A restarted node is another member.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MemberId([u8; 16]);

impl MemberId {
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for MemberId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .iter()
            .try_for_each(|byte| write!(formatter, "{byte:02x}"))
    }
}

impl fmt::Debug for MemberId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "MemberId({self})")
    }
}

/// Where one shard is served.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShardSeat {
    /// No member was live when the shard was last assigned.
    Vacant,
    Active(MemberId),
    /// `from` has to let go of the shard before `to` can serve it.
    Handoff {
        from: MemberId,
        to: MemberId,
    },
}

impl ShardSeat {
    /// The member that serves the shard, or will as soon as it holds the lease.
    #[must_use]
    pub const fn designated(self) -> Option<MemberId> {
        match self {
            Self::Vacant => None,
            Self::Active(member) | Self::Handoff { to: member, .. } => Some(member),
        }
    }
}

/// The seat of every shard of one group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardSeats {
    seats: Vec<ShardSeat>,
}

impl ShardSeats {
    #[must_use]
    pub fn vacant(count: ShardCount) -> Self {
        Self {
            seats: count.shards().map(|_shard| ShardSeat::Vacant).collect(),
        }
    }

    /// Seats read from storage, or `None` when there is not one for every shard.
    #[must_use]
    pub fn from_seats(count: ShardCount, seats: Vec<ShardSeat>) -> Option<Self> {
        (seats.len() == usize::from(count.get().get())).then_some(Self { seats })
    }

    #[must_use]
    pub fn seat(&self, shard: ShardId) -> ShardSeat {
        self.seats
            .get(usize::from(shard.get()))
            .copied()
            .unwrap_or(ShardSeat::Vacant)
    }

    pub fn iter(&self) -> impl Iterator<Item = ShardSeat> {
        self.seats.iter().copied()
    }

    /// Seat every shard at a live member and even out the load.
    ///
    /// `holders` names the member whose lease on a shard has not ended. No more than an
    /// eighth of the shards are in a handoff at once, so most of the group is served
    /// throughout a move. The result depends on the arguments alone.
    #[must_use]
    pub fn rebalanced(
        &self,
        count: ShardCount,
        live: &BTreeSet<MemberId>,
        holders: &BTreeMap<ShardId, MemberId>,
    ) -> Self {
        let mut plan = SeatPlan::new(live);
        let settled: Vec<ShardSeat> = count
            .shards()
            .map(|shard| settle(self.seat(shard), live, holders.get(&shard)))
            .collect();
        for member in settled.iter().filter_map(|seat| seat.designated()) {
            plan.take(member);
        }
        let mut seats: Vec<ShardSeat> = settled
            .into_iter()
            .map(|seat| match seat {
                ShardSeat::Vacant => plan
                    .least_loaded()
                    .inspect(|member| plan.take(*member))
                    .map_or(ShardSeat::Vacant, ShardSeat::Active),
                seated => seated,
            })
            .collect();
        let moving = seats
            .iter()
            .filter(|seat| matches!(seat, ShardSeat::Handoff { .. }))
            .count();
        let mut moves = moving..usize::from(count.get().get()).div_ceil(MOVING_SHARE);
        for seat in &mut seats {
            if moves.is_empty() {
                break;
            }
            let ShardSeat::Active(from) = *seat else {
                continue;
            };
            let Some(to) = plan.relief_for(from) else {
                continue;
            };
            plan.leave(from);
            plan.take(to);
            *seat = ShardSeat::Handoff { from, to };
            let _made = moves.next();
        }
        Self { seats }
    }
}

/// At most one shard in this many is in a handoff at once.
const MOVING_SHARE: usize = 8;

/// `seat` after what became of its members and of the lease on its shard.
fn settle(seat: ShardSeat, live: &BTreeSet<MemberId>, holder: Option<&MemberId>) -> ShardSeat {
    match seat {
        ShardSeat::Active(member) if live.contains(&member) => seat,
        ShardSeat::Handoff { from, to } if live.contains(&to) => {
            if live.contains(&from) && holder == Some(&from) {
                seat
            } else {
                ShardSeat::Active(to)
            }
        }
        ShardSeat::Handoff { from, .. } if live.contains(&from) => ShardSeat::Active(from),
        ShardSeat::Vacant | ShardSeat::Active(_) | ShardSeat::Handoff { .. } => ShardSeat::Vacant,
    }
}

/// How many shards each live member serves under the plan so far.
struct SeatPlan {
    loads: BTreeMap<MemberId, usize>,
}

impl SeatPlan {
    fn new(live: &BTreeSet<MemberId>) -> Self {
        Self {
            loads: live.iter().map(|member| (*member, 0)).collect(),
        }
    }

    /// The first of the members with the fewest shards.
    fn least_loaded(&self) -> Option<MemberId> {
        self.loads
            .iter()
            .min_by_key(|(_, load)| **load)
            .map(|(member, _)| *member)
    }

    /// A member that would still have fewer shards than `from` has now.
    fn relief_for(&self, from: MemberId) -> Option<MemberId> {
        let to = self.least_loaded()?;
        let after = self.loads.get(&to)?.checked_add(1)?;
        (after < *self.loads.get(&from)?).then_some(to)
    }

    fn take(&mut self, member: MemberId) {
        if let Some(load) = self.loads.get_mut(&member) {
            // The loads together count the shards, of which there are at most `u16::MAX`.
            *load = load.checked_add(1).expect("a load counts shards");
        }
    }

    fn leave(&mut self, member: MemberId) {
        if let Some(load) = self.loads.get_mut(&member) {
            *load = load.checked_sub(1).expect("the member serves the shard");
        }
    }
}
