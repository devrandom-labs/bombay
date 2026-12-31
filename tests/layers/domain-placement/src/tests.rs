use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;
use std::time::Duration;

use proptest::prelude::*;

use crate::placement::{
    LeaseTerm, LeaseTermError, MemberId, ShardCount, ShardId, ShardSeat, ShardSeats, shard_for_key,
};

fn count(shards: u16) -> ShardCount {
    ShardCount::new(NonZeroU16::new(shards).unwrap())
}

fn member(number: u8) -> MemberId {
    MemberId::from_bytes([number; 16])
}

fn members(numbers: &[u8]) -> BTreeSet<MemberId> {
    numbers.iter().copied().map(member).collect()
}

fn loads(seats: &ShardSeats) -> BTreeMap<MemberId, usize> {
    let mut loads = BTreeMap::new();
    for designated in seats.iter().filter_map(ShardSeat::designated) {
        *loads.entry(designated).or_insert(0) += 1;
    }
    loads
}

fn handoffs(seats: &ShardSeats) -> usize {
    seats
        .iter()
        .filter(|seat| matches!(seat, ShardSeat::Handoff { .. }))
        .count()
}

/// The lease holders when every member serves exactly what it is seated at.
fn holders(seats: &ShardSeats, shards: ShardCount) -> BTreeMap<ShardId, MemberId> {
    shards
        .shards()
        .filter_map(|shard| match seats.seat(shard) {
            ShardSeat::Vacant => None,
            ShardSeat::Active(member) | ShardSeat::Handoff { from: member, .. } => {
                Some((shard, member))
            }
        })
        .collect()
}

/// Stored rows are found by these numbers, so they may never change.
#[test]
fn the_shard_map_is_pinned() {
    let shards = ShardCount::standard();
    let mapped: Vec<u16> = [
        b"".as_slice(),
        b"a",
        b"tenant-1",
        b"tenant-2",
        b"account/0001",
        &[0xff; 1024],
    ]
    .into_iter()
    .map(|key| shard_for_key(key, shards).get())
    .collect();
    assert_eq!(mapped, [72, 162, 122, 177, 236, 238]);
}

#[test]
fn one_shard_holds_every_key() {
    assert_eq!(shard_for_key(b"anything", count(1)).get(), 0);
}

#[test]
fn a_shard_outside_the_count_does_not_exist() {
    let shards = count(3);
    assert_eq!(shards.shard(2).map(ShardId::get), Some(2));
    assert_eq!(shards.shard(3), None);
}

#[test]
fn a_shard_and_a_count_read_as_their_numbers() {
    let shards = count(64);
    let last = shards.shard(63).expect("the last of 64 shards exists");

    assert_eq!(shards.to_string(), "64");
    assert_eq!(last.to_string(), "63");
    assert_eq!(count(u16::MAX).to_string(), "65535");
    assert_eq!(count(1).shard(0).expect("one shard").to_string(), "0");
}

#[test]
fn a_lease_window_excludes_the_guard() {
    let term = LeaseTerm::new(Duration::from_secs(15), Duration::from_secs(3)).unwrap();
    assert_eq!(term.stored_ttl().get(), 15_000);
    assert_eq!(term.window(), Duration::from_secs(12));
    assert_eq!(term.renew_every(), Duration::from_secs(4));
}

#[test]
fn a_guard_as_long_as_the_lease_is_refused() {
    let ttl = Duration::from_secs(2);
    assert_eq!(
        LeaseTerm::new(ttl, ttl),
        Err(LeaseTermError::GuardCoversLease { ttl, guard: ttl })
    );
}

#[test]
fn a_lease_the_store_cannot_count_is_refused() {
    for ttl in [Duration::ZERO, Duration::from_micros(1_500), Duration::MAX] {
        assert_eq!(
            LeaseTerm::new(ttl, Duration::ZERO),
            Err(LeaseTermError::Unrepresentable { ttl })
        );
    }
}

#[test]
fn a_member_reads_as_its_bytes_in_hexadecimal() {
    assert_eq!(member(1).to_string(), "01010101010101010101010101010101");
    assert_eq!(
        format!("{:?}", member(0xab)),
        "MemberId(abababababababababababababababab)"
    );
}

#[test]
fn the_first_member_gets_every_shard() {
    let shards = count(16);
    let seats = ShardSeats::vacant(shards).rebalanced(shards, &members(&[1]), &BTreeMap::new());
    assert_eq!(loads(&seats), BTreeMap::from([(member(1), 16)]));
    assert_eq!(handoffs(&seats), 0);
}

#[test]
fn a_joining_member_gets_its_share_in_steps() {
    let shards = count(16);
    let live = members(&[1, 2]);
    let mut seats = ShardSeats::vacant(shards).rebalanced(shards, &members(&[1]), &BTreeMap::new());

    seats = seats.rebalanced(shards, &live, &holders(&seats, shards));
    assert_eq!(handoffs(&seats), 2);
    let waiting = seats.rebalanced(shards, &live, &holders(&seats, shards));
    assert_eq!(
        waiting, seats,
        "a handoff waits while its source holds the lease"
    );

    for _round in 0..4 {
        seats = seats.rebalanced(shards, &live, &BTreeMap::new());
    }
    assert_eq!(handoffs(&seats), 0);
    assert_eq!(
        loads(&seats),
        BTreeMap::from([(member(1), 8), (member(2), 8)])
    );
    assert_eq!(
        seats.rebalanced(shards, &live, &holders(&seats, shards)),
        seats
    );
}

#[test]
fn moves_end_once_the_members_serve_equally_many() {
    let shards = count(24);
    let uneven: Vec<ShardSeat> = [(1, 14), (2, 10)]
        .into_iter()
        .flat_map(|(number, held)| vec![ShardSeat::Active(member(number)); held])
        .collect();
    let seats = ShardSeats::from_seats(shards, uneven).unwrap();
    // Three shards may move at once, and the second move already evens the members out.
    let after = seats.rebalanced(shards, &members(&[1, 2]), &holders(&seats, shards));
    assert_eq!(handoffs(&after), 2);
    assert_eq!(
        loads(&after),
        BTreeMap::from([(member(1), 12), (member(2), 12)])
    );
}

#[test]
fn shards_of_a_lost_member_are_seated_again() {
    let shards = count(8);
    let seats = ShardSeats::vacant(shards).rebalanced(shards, &members(&[1, 2]), &BTreeMap::new());
    let after = seats.rebalanced(shards, &members(&[2]), &holders(&seats, shards));
    assert_eq!(loads(&after), BTreeMap::from([(member(2), 8)]));
    assert_eq!(handoffs(&after), 0);
}

#[test]
fn a_handoff_to_a_lost_member_returns_to_its_source() {
    let shards = count(1);
    let moving = ShardSeats::from_seats(
        shards,
        vec![ShardSeat::Handoff {
            from: member(1),
            to: member(2),
        }],
    )
    .unwrap();
    let after = moving.rebalanced(shards, &members(&[1]), &holders(&moving, shards));
    assert_eq!(
        after.iter().collect::<Vec<_>>(),
        [ShardSeat::Active(member(1))]
    );
}

#[test]
fn a_handoff_to_a_lost_member_returns_to_its_source_among_other_members() {
    let shards = count(1);
    let moving = ShardSeats::from_seats(
        shards,
        vec![ShardSeat::Handoff {
            from: member(2),
            to: member(3),
        }],
    )
    .unwrap();
    // A vacant seat would go to the first live member, which is not the source.
    let after = moving.rebalanced(shards, &members(&[1, 2]), &holders(&moving, shards));
    assert_eq!(
        after.iter().collect::<Vec<_>>(),
        [ShardSeat::Active(member(2))]
    );
}

#[test]
fn a_handoff_between_lost_members_is_seated_again() {
    let shards = count(1);
    let moving = ShardSeats::from_seats(
        shards,
        vec![ShardSeat::Handoff {
            from: member(1),
            to: member(2),
        }],
    )
    .unwrap();
    let after = moving.rebalanced(shards, &members(&[3]), &holders(&moving, shards));
    assert_eq!(
        after.iter().collect::<Vec<_>>(),
        [ShardSeat::Active(member(3))]
    );
}

#[test]
fn no_live_member_leaves_every_shard_vacant() {
    let shards = count(4);
    let seats = ShardSeats::vacant(shards).rebalanced(shards, &members(&[1]), &BTreeMap::new());
    assert_eq!(
        seats.rebalanced(shards, &BTreeSet::new(), &BTreeMap::new()),
        ShardSeats::vacant(shards)
    );
}

#[test]
fn seats_of_another_shard_count_are_refused() {
    assert_eq!(
        ShardSeats::from_seats(count(2), vec![ShardSeat::Vacant]),
        None
    );
}

proptest! {
    #[test]
    fn a_key_maps_below_the_count(key: Vec<u8>, shards in prop_oneof![Just(1), Just(u16::MAX), 1..=u16::MAX]) {
        prop_assert!(shard_for_key(&key, count(shards)).get() < shards);
    }

    #[test]
    fn a_steady_group_settles_evenly(
        shards in 1_u16..=64,
        before in proptest::collection::btree_set(0_u8..8, 0..6),
        after in proptest::collection::btree_set(0_u8..8, 1..6),
    ) {
        let shards = count(shards);
        let before: BTreeSet<_> = before.into_iter().map(member).collect();
        let after: BTreeSet<_> = after.into_iter().map(member).collect();
        let mut seats = ShardSeats::vacant(shards).rebalanced(shards, &before, &BTreeMap::new());
        for _round in 0..32 {
            seats = seats.rebalanced(shards, &after, &BTreeMap::new());
        }
        prop_assert_eq!(handoffs(&seats), 0);
        let loads = loads(&seats);
        let most = loads.values().max().copied().unwrap();
        let least = after.iter().map(|live| loads.get(live).copied().unwrap_or(0)).min().unwrap();
        prop_assert!(most - least <= 1);
        prop_assert!(loads.keys().all(|seated| after.contains(seated)));
    }
}
