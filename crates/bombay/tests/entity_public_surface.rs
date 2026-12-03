use core::num::NonZeroUsize;

use bombay::entity::{EntityCapacity, EntityCapacityError};
use tokio::sync::Semaphore;

#[test]
fn capacity_accepts_the_native_maximum_for_both_bounds() {
    let maximum = NonZeroUsize::new(Semaphore::MAX_PERMITS).expect("positive native maximum");
    let capacity = EntityCapacity::new(maximum, maximum);

    assert_eq!(EntityCapacity::MAX_PERMITS, Semaphore::MAX_PERMITS);
    assert!(capacity.is_ok());
}

#[test]
fn capacity_rejects_hydrations_above_the_native_maximum() {
    let value = NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).expect("above the native maximum");
    let capacity = EntityCapacity::new(value, NonZeroUsize::MIN);

    assert_eq!(
        capacity,
        Err(EntityCapacityError::HydrationsAboveMaximum { value })
    );
}

#[test]
fn capacity_rejects_residents_above_the_native_maximum() {
    let value = NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).expect("above the native maximum");
    let capacity = EntityCapacity::new(NonZeroUsize::MIN, value);

    assert_eq!(
        capacity,
        Err(EntityCapacityError::ResidentsAboveMaximum { value })
    );
}

#[test]
fn capacity_reports_hydrations_first_when_both_limits_overflow() {
    let hydrations =
        NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).expect("above the native maximum");
    let capacity = EntityCapacity::new(hydrations, NonZeroUsize::MAX);

    assert_eq!(
        capacity,
        Err(EntityCapacityError::HydrationsAboveMaximum { value: hydrations })
    );
}

#[test]
fn capacity_default_matches_the_documented_standard() {
    const STANDARD: EntityCapacity = EntityCapacity::standard();
    let hydrations = NonZeroUsize::new(2).expect("two concurrent hydrations");
    let residents = NonZeroUsize::new(32).expect("32 residents");
    let explicit = EntityCapacity::new(hydrations, residents).expect("valid standard limits");
    let default = EntityCapacity::default();

    assert_eq!(STANDARD, explicit);
    assert_eq!(default, STANDARD);
}

#[test]
fn ordinary_and_advanced_entity_exports_remain_addressable() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/compile/pass/entity_public_surface.rs");
}

#[test]
fn lifecycle_representation_is_private_to_the_entity_owner() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/entity_lifecycle_representation_is_private.rs");
}
