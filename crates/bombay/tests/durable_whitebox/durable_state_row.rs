//! Whitebox tests of a stored durable state row.

use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis_store::table::ExpiryTick;

use super::{Liveness, PresentRow, StoredRow};

#[test]
fn a_state_expires_at_its_instant_and_not_before() {
    let row = StoredRow::Present(PresentRow {
        state: Arc::new("held"),
        revision: NonZeroU64::MIN,
        expires_at: Some(ExpiryTick::from_raw(10)),
    });
    for (now, seen) in [(9, Some("held")), (10, None), (11, None)] {
        let liveness = row.liveness(ExpiryTick::from_raw(now));
        assert_eq!(row.seen(liveness).map(|state| **state), seen, "at {now}");
    }
}

#[test]
fn a_state_without_expiry_is_always_current() {
    let row = StoredRow::Present(PresentRow {
        state: Arc::new("held"),
        revision: NonZeroU64::MIN,
        expires_at: None,
    });
    assert_eq!(
        row.liveness(ExpiryTick::from_raw(u64::MAX)),
        Liveness::Current
    );
}

#[test]
fn an_expired_row_keeps_its_revision_as_the_fence() {
    let revision = NonZeroU64::new(7).expect("seven is nonzero");
    let row = StoredRow::Present(PresentRow {
        state: Arc::new("held"),
        revision,
        expires_at: Some(ExpiryTick::from_raw(1)),
    });
    assert_eq!(row.liveness(ExpiryTick::from_raw(1)), Liveness::Expired);
    assert_eq!(row.revision(), Some(revision));
}
