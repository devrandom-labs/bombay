//! Whitebox tests of the shutdown budget and its deadlines.

use core::time::Duration;

use tokio::time::Instant;

use super::{ShutdownBudget, ShutdownBudgetError};

const TOTAL: Duration = Duration::from_secs(3);
const NANOSECOND: Duration = Duration::from_nanos(1);

#[test]
fn budget_boundaries() {
    assert_eq!(
        ShutdownBudget::new(Duration::ZERO, Duration::ZERO),
        Err(ShutdownBudgetError::ZeroTotal)
    );
    assert_eq!(
        ShutdownBudget::new(TOTAL, TOTAL),
        Err(ShutdownBudgetError::ReserveNotShorter {
            total: TOTAL,
            store_reserve: TOTAL,
        })
    );
    let almost_total = TOTAL
        .checked_sub(NANOSECOND)
        .expect("longer than a nanosecond");
    let above = ShutdownBudget::MAX_TOTAL + NANOSECOND;
    assert_eq!(
        ShutdownBudget::new(above, Duration::ZERO),
        Err(ShutdownBudgetError::TotalAboveMaximum { total: above })
    );
    assert!(ShutdownBudget::new(ShutdownBudget::MAX_TOTAL, Duration::ZERO).is_ok());

    let start = Instant::now();
    for (store_reserve, before_reserve) in [(almost_total, NANOSECOND), (Duration::ZERO, TOTAL)] {
        let deadlines = ShutdownBudget::new(TOTAL, store_reserve)
            .expect("a reserve shorter than the total")
            .deadlines(start);
        assert_eq!(deadlines.before_reserve, start + before_reserve);
        assert_eq!(deadlines.total, start + TOTAL);
    }
}

#[test]
fn standard_keeps_ten_of_its_twenty_five_seconds_for_the_store() {
    assert_eq!(
        ShutdownBudget::new(Duration::from_secs(25), Duration::from_secs(10)),
        Ok(ShutdownBudget::standard())
    );
}
