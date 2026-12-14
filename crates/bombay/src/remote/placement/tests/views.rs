use super::*;
use crate::ports::placement::{Lease, PlacementClaim, PlacementRow};

fn epoch(raw: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(raw).expect("positive epoch"))
}

fn cache(max_scopes: usize) -> PlacementViewCache {
    PlacementViewCache::new(
        PlacementViewConfig::standard()
            .with_max_scopes(NonZeroUsize::new(max_scopes).expect("positive bound")),
    )
}

/// An open read of `scope` held by `holder` at `epoch` until `expires_at`, observed at `now`.
fn held(
    scope: &PlacementScope,
    holder: &Holder,
    epoch: OwnershipEpoch,
    expires_at: u64,
    now: u64,
) -> PlacementRead {
    let lease = Lease::from_stored(
        holder.clone(),
        epoch,
        NonZeroU64::new(expires_at).expect("positive expiry"),
    );
    PlacementRead::open(
        PlacementRow {
            scope: scope.clone(),
            ownership: Ownership::Held(lease),
            now: AuthorityTime(now),
        },
        PlacementClaim {
            scope: scope.clone(),
            holder: holder.clone(),
            epoch,
        },
    )
    .expect("matching scope")
}

fn vacant(scope: &PlacementScope, epoch: OwnershipEpoch, now: u64) -> PlacementRead {
    PlacementRead::source_unavailable(PlacementRow {
        scope: scope.clone(),
        ownership: Ownership::Vacant(epoch),
        now: AuthorityTime(now),
    })
}

#[test]
fn a_held_read_behind_its_vacated_epoch_never_resurrects_the_grant() {
    let views = cache(4);
    let scope = counter_scope();
    let released = vacant(&scope, epoch(1), 5);
    views.record(&scope, released.clone());
    views.record(&scope, held(&scope, &peer_holder(), epoch(1), 100, 7));
    assert_eq!(views.observed(&scope), Some(released));
}

#[test]
fn same_tick_supersession_keeps_the_newer_epoch() {
    let views = cache(4);
    let scope = counter_scope();
    let newer = held(&scope, &peer_holder(), epoch(2), 100, 3);
    views.record(&scope, newer.clone());
    views.record(&scope, held(&scope, &host_holder(), epoch(1), 100, 3));
    assert_eq!(views.observed(&scope), Some(newer));
    let newest = held(&scope, &host_holder(), epoch(3), 100, 1);
    views.record(&scope, newest.clone());
    assert_eq!(views.observed(&scope), Some(newest));
}

#[test]
fn equal_progression_falls_back_to_authority_time() {
    let views = cache(4);
    let scope = counter_scope();
    let current = held(&scope, &peer_holder(), epoch(1), 100, 5);
    views.record(&scope, current.clone());
    views.record(&scope, held(&scope, &peer_holder(), epoch(1), 50, 4));
    assert_eq!(views.observed(&scope), Some(current));
    let renewed = held(&scope, &peer_holder(), epoch(1), 120, 5);
    views.record(&scope, renewed.clone());
    assert_eq!(views.observed(&scope), Some(renewed));
}

#[test]
fn an_unavailable_read_fails_closed_and_keeps_the_high_water() {
    let views = cache(4);
    let scope = counter_scope();
    views.record(&scope, vacant(&scope, epoch(1), 5));
    views.record(&scope, PlacementRead::unavailable());
    assert_eq!(views.observed(&scope), Some(PlacementRead::unavailable()));
    views.record(&scope, held(&scope, &peer_holder(), epoch(1), 100, 6));
    assert_eq!(views.observed(&scope), Some(PlacementRead::unavailable()));
    let successor = held(&scope, &peer_holder(), epoch(2), 100, 6);
    views.record(&scope, successor.clone());
    assert_eq!(views.observed(&scope), Some(successor));
}

#[test]
fn a_foreign_scope_row_sets_no_high_water() {
    let views = cache(4);
    let scope = counter_scope();
    let foreign = vacant(&actor_scope("Ledger"), epoch(9), 9);
    views.record(&scope, foreign.clone());
    assert_eq!(views.observed(&scope), Some(foreign));
    let own = held(&scope, &peer_holder(), epoch(1), 100, 1);
    views.record(&scope, own.clone());
    assert_eq!(views.observed(&scope), Some(own));
}

#[test]
fn the_cache_evicts_its_least_recently_recorded_scope_at_capacity() {
    let views = cache(2);
    let [first, second, third] = ["First", "Second", "Third"].map(actor_scope);
    views.record(&first, vacant(&first, epoch(1), 1));
    views.record(&second, vacant(&second, epoch(1), 1));
    views.record(&first, vacant(&first, epoch(2), 2));
    views.record(&third, vacant(&third, epoch(1), 1));
    assert_eq!(views.observed(&second), None);
    assert_eq!(views.observed(&first), Some(vacant(&first, epoch(2), 2)));
    assert_eq!(views.observed(&third), Some(vacant(&third, epoch(1), 1)));
}

fn unassigned(scope: &PlacementScope, now: u64) -> PlacementRead {
    PlacementRead::source_unavailable(PlacementRow {
        scope: scope.clone(),
        ownership: Ownership::Unassigned,
        now: AuthorityTime(now),
    })
}

#[test]
fn a_same_tick_read_with_an_earlier_expiry_never_shortens_a_renewed_lease() {
    let views = cache(4);
    let scope = counter_scope();
    let renewed = held(&scope, &peer_holder(), epoch(1), 120, 5);
    views.record(&scope, renewed.clone());
    views.record(&scope, held(&scope, &peer_holder(), epoch(1), 100, 5));
    assert_eq!(views.observed(&scope), Some(renewed));
}

#[test]
fn unassigned_orders_before_every_issued_epoch() {
    let views = cache(4);
    let scope = counter_scope();
    views.record(&scope, unassigned(&scope, 1));
    let first = held(&scope, &peer_holder(), epoch(1), 100, 1);
    views.record(&scope, first.clone());
    assert_eq!(views.observed(&scope), Some(first));
    let released = vacant(&scope, epoch(1), 2);
    views.record(&scope, released.clone());
    views.record(&scope, unassigned(&scope, 3));
    assert_eq!(views.observed(&scope), Some(released));
}
