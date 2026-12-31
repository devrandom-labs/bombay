use communication::{Config, ControlDebt, HighLane};
use core::num::NonZeroUsize;

// Communication requires the rounded power of two to be below 2^31 slots.
// A larger minimum would round past that native limit before allocation.
const MAX_CAPACITY: usize = 1 << 30;

/// High messages a busy high lane may yield before one waiting normal message.
const HIGH_AGING: NonZeroUsize =
    NonZeroUsize::new(8).expect("a prioritized mailbox still serves its normal lane");

/// Queued controls, as a multiple of the user slots, past which the control
/// lane is served in longer runs.
const CONTROL_DEBT_FACTOR: NonZeroUsize =
    NonZeroUsize::new(4).expect("control debt starts above an empty control lane");

/// Controls served before one waiting user message while in control debt.
const CONTROL_DEBT_AGING: NonZeroUsize =
    NonZeroUsize::new(64).expect("control debt still serves the user lanes");

/// A validated bounded user-mailbox size.
///
/// Communication rounds a positive requested minimum up to a power of two,
/// with a floor of two. The largest supported capacity is 2^30 slots.
/// This value stores that effective capacity once; it does not allocate slots.
/// An actor with high-priority methods gets the same number of slots again in
/// its high lane.
///
/// The validated representation cannot be forged:
///
/// ```compile_fail,E0423
/// # #[cfg(bombay_runtime_layer_check)]
/// # extern crate bombay_runtime as bombay;
/// # #[cfg(all(bombay_layer_check, not(bombay_runtime_layer_check)))]
/// # extern crate bombay_remote as bombay;
/// let capacity = bombay::MailboxCapacity(core::num::NonZeroUsize::MIN);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailboxCapacity {
    slots: NonZeroUsize,
    lanes: UserLanes,
}

/// The user lanes a mailbox of this capacity is allocated with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UserLanes {
    Normal,
    HighAndNormal,
}

impl MailboxCapacity {
    /// Validate the requested minimum before transferring or allocating a mailbox.
    ///
    /// # Errors
    /// Returns the original minimum if it is zero or exceeds the largest
    /// supported capacity. No mailbox is allocated during validation.
    pub fn new(minimum: usize) -> Result<Self, MailboxCapacityError> {
        if minimum == 0 || minimum > MAX_CAPACITY {
            return Err(MailboxCapacityError { minimum });
        }
        let effective = minimum
            .max(2)
            .checked_next_power_of_two()
            .and_then(NonZeroUsize::new)
            .ok_or(MailboxCapacityError { minimum })?;
        Ok(Self {
            slots: effective,
            lanes: UserLanes::Normal,
        })
    }

    /// The effective number of user-message slots.
    #[must_use]
    pub const fn get(self) -> usize {
        self.slots.get()
    }

    /// The same capacity with a high lane beside the normal one.
    ///
    /// Actors created beneath a prioritized actor inherit its capacity, so a
    /// supervised or pooled actor keeps the lane its methods declare.
    pub(crate) const fn prioritized(self) -> Self {
        Self {
            slots: self.slots,
            lanes: UserLanes::HighAndNormal,
        }
    }

    /// The Communication configuration of a mailbox with this capacity.
    pub(crate) fn config(self) -> Config {
        let config = Config::new(self.slots.get());
        // A depth no `usize` can count is a depth no backlog can reach.
        let config = match self.slots.checked_mul(CONTROL_DEBT_FACTOR) {
            Some(depth) => config.with_control_debt(ControlDebt::new(depth, CONTROL_DEBT_AGING)),
            None => config,
        };
        match self.lanes {
            UserLanes::Normal => config,
            UserLanes::HighAndNormal => {
                config.with_high_lane(HighLane::new(self.slots).with_aging(HIGH_AGING))
            }
        }
    }
}

impl Default for MailboxCapacity {
    fn default() -> Self {
        Self {
            slots: NonZeroUsize::new(1_024).expect("the existing bounded default is nonzero"),
            lanes: UserLanes::Normal,
        }
    }
}

/// Rejected sizing with the original requested minimum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("mailbox minimum {minimum} must be between 1 and {}", MAX_CAPACITY)]
pub struct MailboxCapacityError {
    /// The complete original requested minimum.
    pub minimum: usize,
}

#[cfg(test)]
mod tests {
    use communication::{Mailbox, Received, UserPriority, mailbox_channel};

    use super::MailboxCapacity;

    #[test]
    fn only_a_prioritized_mailbox_allocates_a_high_lane() {
        let capacity = MailboxCapacity::new(4).expect("four slots are in range");
        let normal = mailbox_channel::<(), ()>(capacity.config());
        let prioritized = mailbox_channel::<(), ()>(capacity.prioritized().config());

        assert!(normal.actor_ref.high().is_none());
        assert!(prioritized.actor_ref.high().is_some());
    }

    #[tokio::test]
    async fn a_prioritized_mailbox_serves_the_high_lane_before_an_older_normal_item() {
        let capacity = MailboxCapacity::new(4)
            .expect("four slots are in range")
            .prioritized();
        let Mailbox {
            control: _control,
            owner: _owner,
            actor_ref,
            mut consumer,
        } = mailbox_channel::<(), &str>(capacity.config());
        let high = actor_ref.high().expect("the mailbox has a high lane");
        actor_ref
            .try_send("older normal")
            .expect("the normal lane has room");
        high.try_send("newer high").expect("the high lane has room");

        assert_eq!(
            consumer.recv().await,
            Some(Received::User {
                priority: UserPriority::High,
                item: "newer high",
            })
        );
        assert_eq!(
            consumer.recv().await,
            Some(Received::User {
                priority: UserPriority::Normal,
                item: "older normal",
            })
        );
    }
}
