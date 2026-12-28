//! Deliveries that reserved admission and have not resolved.

use core::num::NonZeroUsize;

/// Number of delivery operations that reserved admission but have not resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationCount {
    /// Every reserved delivery has either enqueued or recovered its command.
    Drained,
    /// One or more delivery operations remain unresolved.
    Pending(NonZeroUsize),
}

impl ReservationCount {
    pub(super) fn from_len(value: usize) -> Self {
        match NonZeroUsize::new(value) {
            Some(pending) => Self::Pending(pending),
            None => Self::Drained,
        }
    }

    pub(super) fn reserve(self) -> Self {
        match self {
            Self::Drained => Self::Pending(NonZeroUsize::MIN),
            // Overflow is structurally unreachable: every reservation is held by
            // one live dispatch operation, and that many live operations cannot
            // fit in the address space.
            Self::Pending(value) => Self::Pending(
                NonZeroUsize::new(
                    value
                        .get()
                        .checked_add(1)
                        .expect("reservations bounded by live dispatches"),
                )
                .expect("non-zero count remains non-zero"),
            ),
        }
    }

    pub(super) fn resolve(self) -> ReservationResolution {
        match self {
            Self::Drained => ReservationResolution::Unexpected,
            Self::Pending(value) => match value.get().checked_sub(1).and_then(NonZeroUsize::new) {
                Some(remaining) => ReservationResolution::Pending(Self::Pending(remaining)),
                None => ReservationResolution::Drained,
            },
        }
    }
}

pub(super) enum ReservationResolution {
    Unexpected,
    Pending(ReservationCount),
    Drained,
}
