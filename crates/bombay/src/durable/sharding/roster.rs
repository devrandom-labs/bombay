//! The rows in which a group records its members and the seats of its shards.

use core::num::NonZeroU32;
use std::collections::BTreeMap;

use mnesis_store::bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::super::error_cause::SharedError;
use super::super::job::codec::{VersionedError, decode_versioned, encode_versioned};
use super::{MemberAddress, ShardOwner};
use crate::domain::placement::{MemberId, ShardCount, ShardSeat, ShardSeats};

const ROSTER_VERSION: NonZeroU32 = NonZeroU32::MIN;

/// Why a row of the group could not be read or written.
#[derive(Debug, thiserror::Error)]
pub(super) enum RosterError {
    #[error("a row of the shard group is malformed: {0}")]
    Malformed(#[from] VersionedError),
    #[error("a row of the shard group could not be encoded: {0}")]
    Encode(#[source] SharedError),
    #[error("the shard group seats a member it does not name")]
    UnknownMember,
    #[error("the shard group does not seat every shard once")]
    OtherShardCount,
    #[error("the shard group has more members than its rows can number")]
    TooManyMembers,
}

#[derive(Serialize, Deserialize)]
struct MemberBody {
    member: [u8; 16],
    address: Option<MemberAddress>,
}

impl From<&ShardOwner> for MemberBody {
    fn from(owner: &ShardOwner) -> Self {
        Self {
            member: *owner.member.as_bytes(),
            address: owner.address.clone(),
        }
    }
}

impl From<MemberBody> for ShardOwner {
    fn from(body: MemberBody) -> Self {
        Self::new(MemberId::from_bytes(body.member), body.address)
    }
}

pub(super) fn encode_member(owner: &ShardOwner) -> Result<Bytes, RosterError> {
    encode_versioned(ROSTER_VERSION, &MemberBody::from(owner)).map_err(RosterError::Encode)
}

pub(super) fn decode_member(bytes: &[u8]) -> Result<ShardOwner, RosterError> {
    Ok(decode_versioned::<MemberBody>(ROSTER_VERSION, bytes)?.into())
}

/// A seat whose members are numbered by their position in the roster.
#[derive(Clone, Copy, Serialize, Deserialize)]
enum SeatBody {
    Vacant,
    Active(u16),
    Handoff { from: u16, to: u16 },
}

#[derive(Serialize, Deserialize)]
struct RosterBody {
    members: Vec<MemberBody>,
    seats: Vec<SeatBody>,
}

/// Who serves each shard, as the group's assigner last recorded it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ShardRoster {
    pub(super) members: BTreeMap<MemberId, ShardOwner>,
    pub(super) seats: ShardSeats,
}

impl ShardRoster {
    pub(super) fn vacant(count: ShardCount) -> Self {
        Self {
            members: BTreeMap::new(),
            seats: ShardSeats::vacant(count),
        }
    }

    pub(super) fn encode(&self) -> Result<Bytes, RosterError> {
        let numbers: BTreeMap<MemberId, u16> = self.members.keys().copied().zip(0..).collect();
        if numbers.len() != self.members.len() {
            return Err(RosterError::TooManyMembers);
        }
        let number = |member| {
            numbers
                .get(&member)
                .copied()
                .ok_or(RosterError::UnknownMember)
        };
        let seats = self
            .seats
            .iter()
            .map(|seat| {
                Ok(match seat {
                    ShardSeat::Vacant => SeatBody::Vacant,
                    ShardSeat::Active(member) => SeatBody::Active(number(member)?),
                    ShardSeat::Handoff { from, to } => SeatBody::Handoff {
                        from: number(from)?,
                        to: number(to)?,
                    },
                })
            })
            .collect::<Result<_, RosterError>>()?;
        let body = RosterBody {
            members: self.members.values().map(MemberBody::from).collect(),
            seats,
        };
        encode_versioned(ROSTER_VERSION, &body).map_err(RosterError::Encode)
    }

    pub(super) fn decode(count: ShardCount, bytes: &[u8]) -> Result<Self, RosterError> {
        let body: RosterBody = decode_versioned(ROSTER_VERSION, bytes)?;
        let members: Vec<ShardOwner> = body.members.into_iter().map(ShardOwner::from).collect();
        let numbered = |number: u16| {
            members
                .get(usize::from(number))
                .map(ShardOwner::member)
                .ok_or(RosterError::UnknownMember)
        };
        let seats = body
            .seats
            .into_iter()
            .map(|seat| {
                Ok(match seat {
                    SeatBody::Vacant => ShardSeat::Vacant,
                    SeatBody::Active(member) => ShardSeat::Active(numbered(member)?),
                    SeatBody::Handoff { from, to } => ShardSeat::Handoff {
                        from: numbered(from)?,
                        to: numbered(to)?,
                    },
                })
            })
            .collect::<Result<_, RosterError>>()?;
        Ok(Self {
            seats: ShardSeats::from_seats(count, seats).ok_or(RosterError::OtherShardCount)?,
            members: members
                .into_iter()
                .map(|owner| (owner.member(), owner))
                .collect(),
        })
    }
}
