use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;

use super::{AuthorizationRefusal, CallerSession, PrincipalAid};

/// Why a sequence cannot claim a fresh admission.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayRefusal {
    Replayed,
    TooOld,
    Exhausted,
    SessionCapacity,
}

/// The sender has exhausted its session's sequences and must rotate to a fresh session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SequenceExhausted;

/// The sender's increasing sequence within a single runtime session.
#[derive(Debug, Default)]
pub struct RequestSequence {
    next: u64,
}

impl RequestSequence {
    /// Allocate a sequence. The first is zero and `u64::MAX` is reserved.
    ///
    /// # Errors
    /// Returns `SequenceExhausted` without changing state at the reserved value.
    pub fn issue(&mut self) -> Result<u64, SequenceExhausted> {
        let sequence = self.next;
        self.next = sequence.checked_add(1).ok_or(SequenceExhausted)?;
        Ok(sequence)
    }
}

/// Bounded replay state and principal revocation floor for one deployment and
/// receiving runtime.
pub struct ReplayWindow {
    sessions: BTreeMap<CallerSession, SequenceWindow>,
    min_authority_revisions: BTreeMap<PrincipalAid, u64>,
    revocation_order: VecDeque<PrincipalAid>,
    capacity: NonZeroUsize,
}

#[derive(Clone, Copy)]
struct SequenceWindow {
    highest: u64,
    // Bit zero is `highest`. Bit n is `highest - n`.
    seen: u64,
    // Highest `authority_revision` observed on this runtime session so duplicate
    // or out-of-order `evict_principal` calls never wipe post-rotation replay masks.
    max_seen_revision: u64,
}

impl ReplayWindow {
    /// Configure the total number of caller sessions this receiver can track.
    #[must_use]
    pub fn new(sessions: NonZeroUsize) -> Self {
        Self {
            sessions: BTreeMap::new(),
            min_authority_revisions: BTreeMap::new(),
            revocation_order: VecDeque::new(),
            capacity: sessions,
        }
    }

    /// Purge tracked replay sessions belonging to `revoked` that have only ever
    /// operated below the effective `min_authority_revision` floor, and record
    /// the monotonic floor (`B11`).
    ///
    /// Sessions that have already rotated in-place to `>= effective_floor` keep
    /// their anti-replay bitmask intact across idempotent or out-of-order calls.
    pub fn evict_principal(
        &mut self,
        revoked: &PrincipalAid,
        min_authority_revision: u64,
    ) -> usize {
        let effective_floor = self
            .min_authority_revisions
            .get(revoked)
            .copied()
            .unwrap_or(0)
            .max(min_authority_revision);

        let before = self.sessions.len();
        self.sessions.retain(|session, window| {
            &session.principal != revoked || window.max_seen_revision >= effective_floor
        });
        let evicted = before.saturating_sub(self.sessions.len());

        if effective_floor > 0 {
            if let Some(floor) = self.min_authority_revisions.get_mut(revoked) {
                *floor = effective_floor;
                if let Some(pos) = self
                    .revocation_order
                    .iter()
                    .position(|queued| queued == revoked)
                {
                    drop(self.revocation_order.remove(pos));
                }
                self.revocation_order.push_back(revoked.clone());
            } else {
                if self.min_authority_revisions.len() >= self.capacity.get()
                    && let Some(oldest) = self.revocation_order.pop_front()
                {
                    self.min_authority_revisions.remove(&oldest);
                }
                self.min_authority_revisions
                    .insert(revoked.clone(), effective_floor);
                self.revocation_order.push_back(revoked.clone());
            }
        }
        evicted
    }

    /// Whether `principal` has an active positive revocation floor recorded.
    ///
    /// Used for roles that carry no authority revision in their wire claim
    /// (such as a `ForwardingHop` gateway or a non-issuing delegated leaf caller).
    #[must_use]
    pub fn is_principal_evicted(&self, principal: &PrincipalAid) -> bool {
        self.min_authority_revisions.contains_key(principal)
    }

    /// Check whether `authority_revision` satisfies any recorded revocation
    /// floor for `principal`.
    ///
    /// # Errors
    /// Returns [`AuthorizationRefusal::Stale`] when `principal` was evicted
    /// with a higher `min_authority_revision`.
    pub fn check_authority_revision(
        &self,
        principal: &PrincipalAid,
        authority_revision: u64,
    ) -> Result<(), AuthorizationRefusal> {
        if let Some(&min_revision) = self.min_authority_revisions.get(principal)
            && authority_revision < min_revision
        {
            return Err(AuthorizationRefusal::Stale);
        }
        Ok(())
    }

    /// Check whether a sequence could be reserved without changing replay state.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn inspect(&self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.after(caller, sequence, 0).map(|_| ())
    }

    /// Claim an unseen sequence at revision `0`. A refused reservation leaves the window intact.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve(&mut self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.reserve_at_revision(caller, sequence, 0)
    }

    /// Claim an unseen sequence while recording `authority_revision` on the
    /// session's window so post-rotation replay masks survive duplicate evictions.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve_at_revision(
        &mut self,
        caller: &CallerSession,
        sequence: u64,
        authority_revision: u64,
    ) -> Result<(), ReplayRefusal> {
        let next = self.after(caller, sequence, authority_revision)?;
        if let Some(window) = self.sessions.get_mut(caller) {
            *window = next;
        } else {
            self.sessions.insert(caller.clone(), next);
        }
        Ok(())
    }

    fn after(
        &self,
        caller: &CallerSession,
        sequence: u64,
        authority_revision: u64,
    ) -> Result<SequenceWindow, ReplayRefusal> {
        if sequence == u64::MAX {
            return Err(ReplayRefusal::Exhausted);
        }
        if let Some(window) = self.sessions.get(caller) {
            return window.after(sequence, authority_revision);
        }
        if self.sessions.len() == self.capacity.get() {
            return Err(ReplayRefusal::SessionCapacity);
        }
        Ok(SequenceWindow {
            highest: sequence,
            seen: 1,
            max_seen_revision: authority_revision,
        })
    }
}

impl SequenceWindow {
    fn after(self, sequence: u64, authority_revision: u64) -> Result<Self, ReplayRefusal> {
        let max_seen_revision = self.max_seen_revision.max(authority_revision);
        if sequence > self.highest {
            let distance = sequence - self.highest;
            let seen = if distance < u64::from(u64::BITS) {
                self.seen << distance
            } else {
                0
            };
            return Ok(Self {
                highest: sequence,
                seen: seen | 1,
                max_seen_revision,
            });
        }
        let distance = self.highest - sequence;
        if distance >= u64::from(u64::BITS) {
            return Err(ReplayRefusal::TooOld);
        }
        let bit = 1 << distance;
        if self.seen & bit != 0 {
            return Err(ReplayRefusal::Replayed);
        }
        Ok(Self {
            highest: self.highest,
            seen: self.seen | bit,
            max_seen_revision,
        })
    }
}

#[cfg(test)]
impl RequestSequence {
    #[allow(dead_code, reason = "the transport tests force sequence exhaustion")]
    pub(crate) const fn at(next: u64) -> Self {
        Self { next }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::super::RuntimeSessionId;
    use super::{
        AuthorizationRefusal, CallerSession, PrincipalAid, ReplayWindow, RequestSequence,
        SequenceExhausted,
    };

    const REVOKED_AID: &str = "DKxy2sgzfplyr-tgwIxS19f2OchFHtLwPWD3v4oYimBx";
    const SIBLING_AID: &str = "DFs8BBx86uytIM0D2BhsE5rrqVIT8ef8m2pNceHo4XH2";

    #[test]
    fn request_sequence_reserves_max_without_wrapping() {
        let mut sequence = RequestSequence { next: u64::MAX - 1 };
        let last = sequence.issue();
        assert_eq!(last, Ok(u64::MAX - 1));
        let first_refusal = sequence.issue();
        let retry_refusal = sequence.issue();
        assert_eq!(first_refusal, Err(SequenceExhausted));
        assert_eq!(retry_refusal, Err(SequenceExhausted));
    }

    #[test]
    fn replay_window_evict_principal_purges_sessions_and_fences_stale_revisions() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        let revoked = PrincipalAid::try_from(REVOKED_AID).expect("valid AID");
        let sibling = PrincipalAid::try_from(SIBLING_AID).expect("valid AID");
        let session_a = CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-a")).expect("runtime"),
        };
        let session_b = CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-b")).expect("runtime"),
        };
        let sibling_session = CallerSession {
            principal: sibling.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-c")).expect("runtime"),
        };
        window.reserve(&session_a, 0).expect("admitted");
        window.reserve(&session_b, 4).expect("admitted");
        window.reserve(&sibling_session, 1).expect("admitted");

        let evicted = window.evict_principal(&revoked, 5);
        assert_eq!(evicted, 2);
        assert_eq!(
            window.check_authority_revision(&revoked, 4),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(window.check_authority_revision(&revoked, 5), Ok(()));
        assert_eq!(window.check_authority_revision(&sibling, 0), Ok(()));

        // Monotonic floor: attempting to lower from 5 to 3 keeps 5.
        assert_eq!(window.evict_principal(&revoked, 3), 0);
        assert_eq!(
            window.check_authority_revision(&revoked, 4),
            Err(AuthorizationRefusal::Stale)
        );

        // Post-rotation RPC at revision 5 must remain replay-protected across
        // duplicate (`evict_principal(_, 5)`) and out-of-order (`evict_principal(_, 2)`) evictions.
        window
            .reserve_at_revision(&session_a, 7, 5)
            .expect("post-rotation sequence admitted");
        assert_eq!(window.evict_principal(&revoked, 5), 0);
        assert_eq!(window.evict_principal(&revoked, 2), 0);
        assert_eq!(
            window.reserve_at_revision(&session_a, 7, 5),
            Err(super::ReplayRefusal::Replayed),
            "idempotent or out-of-order eviction must never wipe post-rotation replay masks"
        );
    }

    #[test]
    fn replay_window_evict_principal_ignores_zero_floor() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");

        assert!(!window.is_principal_evicted(&first));
        assert_eq!(window.evict_principal(&first, 0), 0);
        assert!(
            !window.is_principal_evicted(&first),
            "zero floor must never record an active revocation floor"
        );
        assert_eq!(window.evict_principal(&first, 1), 0);
        assert!(window.is_principal_evicted(&first));
    }

    #[test]
    fn replay_window_evict_principal_maintains_bounded_lru_floors() {
        const THIRD_AID: &str = "DBFiI632J68c9x1m-y1g7vG-hB1-H6P7xK5R6V8W9X0Y";
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");
        let second = PrincipalAid::try_from(SIBLING_AID).expect("valid AID 2");
        let third = PrincipalAid::try_from(THIRD_AID).expect("valid AID 3");

        let _ = window.evict_principal(&first, 1);
        let _ = window.evict_principal(&second, 1);
        assert!(window.is_principal_evicted(&first) && window.is_principal_evicted(&second));

        // Refresh `first` to floor 2 so `second` becomes the oldest entry in `revocation_order`.
        let _ = window.evict_principal(&first, 2);
        let _ = window.evict_principal(&third, 1);

        assert!(!window.is_principal_evicted(&second));
        assert!(window.is_principal_evicted(&first) && window.is_principal_evicted(&third));
        assert_eq!(
            window.check_authority_revision(&first, 1),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(window.check_authority_revision(&first, 2), Ok(()));
    }
}
