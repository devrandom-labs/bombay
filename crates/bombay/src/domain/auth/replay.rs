use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use super::{
    AuthorityRevision, AuthorizationRefusal, CallerSession, PrincipalAid, RevocationFloors,
    RuntimeSessionId,
};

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

/// What one [`ReplayWindow::evict_principal`] call left behind.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrincipalEviction {
    /// Caller sessions purged because they never reached the effective floor.
    pub evicted_sessions: usize,
    /// The lowest revision still accepted, which can exceed the requested one.
    pub effective_floor: AuthorityRevision,
}

/// Bounded replay state and principal revocation floor for one deployment and
/// receiving runtime.
pub struct ReplayWindow {
    sessions: BTreeMap<CallerSession, SequenceWindow>,
    revocation_floors: RevocationFloors<PrincipalAid>,
    capacity: NonZeroUsize,
}

#[derive(Clone, Copy)]
struct SequenceWindow {
    highest: u64,
    // Bit zero is `highest`. Bit n is `highest - n`.
    seen: u64,
    // Highest `authority_revision` observed on this runtime session so duplicate
    // or out-of-order `evict_principal` calls never wipe post-rotation replay masks.
    max_seen_revision: AuthorityRevision,
}

impl ReplayWindow {
    /// Configure the total number of caller sessions this receiver can track.
    #[must_use]
    pub fn new(sessions: NonZeroUsize) -> Self {
        Self {
            sessions: BTreeMap::new(),
            revocation_floors: RevocationFloors::new(sessions),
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
        min_authority_revision: AuthorityRevision,
    ) -> PrincipalEviction {
        let effective_floor = self
            .revocation_floors
            .raise(revoked.clone(), min_authority_revision);
        let before = self.sessions.len();
        self.sessions.retain(|session, window| {
            &session.principal != revoked || window.max_seen_revision >= effective_floor
        });
        PrincipalEviction {
            evicted_sessions: before.saturating_sub(self.sessions.len()),
            effective_floor,
        }
    }

    /// Runtime sessions this receiver has admitted requests from under `principal`, but
    /// never at `floor` or above.
    pub fn runtimes_of(
        &self,
        principal: &PrincipalAid,
        floor: AuthorityRevision,
    ) -> impl Iterator<Item = &RuntimeSessionId> {
        self.sessions
            .iter()
            .filter(move |(session, window)| {
                &session.principal == principal && window.max_seen_revision < floor
            })
            .map(|(session, _)| &session.runtime)
    }

    /// Whether this receiver has admitted a request of `session` at `floor` or above.
    #[must_use]
    pub fn has_reached(&self, session: &CallerSession, floor: AuthorityRevision) -> bool {
        self.sessions
            .get(session)
            .is_some_and(|window| window.max_seen_revision >= floor)
    }

    /// Whether a principal other than `principal` has also called as `runtime`.
    #[must_use]
    pub fn is_runtime_claimed_by_other(
        &self,
        runtime: &RuntimeSessionId,
        principal: &PrincipalAid,
    ) -> bool {
        self.sessions
            .keys()
            .any(|session| &session.runtime == runtime && &session.principal != principal)
    }

    /// Borrow the principal floors that outlive the purged sessions.
    #[must_use]
    pub const fn revocation_floors(&self) -> &RevocationFloors<PrincipalAid> {
        &self.revocation_floors
    }

    /// Whether `principal` is refused in a role that carries no revision.
    ///
    /// Used for roles that carry no authority revision in their wire claim
    /// (such as a `ForwardingHop` gateway or a non-issuing delegated leaf caller).
    /// Once the floors saturate, every principal is refused in those roles.
    #[must_use]
    pub fn is_principal_evicted(&self, principal: &PrincipalAid) -> bool {
        self.revocation_floors.is_evicted(principal)
    }

    /// Check whether `authority_revision` satisfies any recorded revocation
    /// floor for `principal`.
    ///
    /// # Errors
    /// Returns [`AuthorizationRefusal::Stale`] when `principal` was evicted
    /// with a higher `min_authority_revision`, or below the overflow floor.
    pub fn check_authority_revision(
        &self,
        principal: &PrincipalAid,
        authority_revision: AuthorityRevision,
    ) -> Result<(), AuthorizationRefusal> {
        self.revocation_floors.check(principal, authority_revision)
    }

    /// Check whether a sequence could be reserved without changing replay state.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn inspect(&self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.after(caller, sequence, AuthorityRevision::ZERO)
            .map(|_| ())
    }

    /// Claim an unseen sequence at revision `0`. A refused reservation leaves the window intact.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve(&mut self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.reserve_at_revision(caller, sequence, AuthorityRevision::ZERO)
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
        authority_revision: AuthorityRevision,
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
        authority_revision: AuthorityRevision,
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
    fn after(
        self,
        sequence: u64,
        authority_revision: AuthorityRevision,
    ) -> Result<Self, ReplayRefusal> {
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

    use super::super::{RevocationFloorState, RevocationFloors, RuntimeSessionId};
    use super::{
        AuthorityRevision, AuthorizationRefusal, CallerSession, PrincipalAid, PrincipalEviction,
        ReplayWindow, RequestSequence, SequenceExhausted,
    };

    const REVOKED_AID: &str = "DKxy2sgzfplyr-tgwIxS19f2OchFHtLwPWD3v4oYimBx";
    const SIBLING_AID: &str = "DFs8BBx86uytIM0D2BhsE5rrqVIT8ef8m2pNceHo4XH2";
    const THIRD_AID: &str = "DBFiI632J68c9x1m-y1g7vG-hB1-H6P7xK5R6V8W9X0Y";
    const UNREVOKED_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    const fn eviction(evicted_sessions: usize, effective_floor: u64) -> PrincipalEviction {
        PrincipalEviction {
            evicted_sessions,
            effective_floor: AuthorityRevision::new(effective_floor),
        }
    }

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
        assert_eq!(
            window
                .runtimes_of(&revoked, AuthorityRevision::new(1))
                .collect::<Vec<_>>(),
            [&session_a.runtime, &session_b.runtime]
        );

        let evicted = window.evict_principal(&revoked, AuthorityRevision::new(5));
        assert_eq!(evicted, eviction(2, 5));
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(4)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(5)),
            Ok(())
        );
        assert_eq!(
            window.check_authority_revision(&sibling, AuthorityRevision::new(0)),
            Ok(())
        );

        // Monotonic floor: attempting to lower from 5 to 3 keeps 5.
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(3)),
            eviction(0, 5)
        );
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(4)),
            Err(AuthorizationRefusal::Stale)
        );

        // Post-rotation RPC at revision 5 must remain replay-protected across
        // duplicate (`evict_principal(_, 5)`) and out-of-order (`evict_principal(_, 2)`) evictions.
        window
            .reserve_at_revision(&session_a, 7, AuthorityRevision::new(5))
            .expect("post-rotation sequence admitted");
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(5)),
            eviction(0, 5)
        );
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(2)),
            eviction(0, 5)
        );
        assert_eq!(
            window.reserve_at_revision(&session_a, 7, AuthorityRevision::new(5)),
            Err(super::ReplayRefusal::Replayed),
            "idempotent or out-of-order eviction must never wipe post-rotation replay masks"
        );
    }

    #[test]
    fn replay_window_sessions_count_as_stale_only_below_the_floor() {
        let rev = AuthorityRevision::new;
        let session = |aid: &str, runtime: &str| CallerSession {
            principal: PrincipalAid::try_from(aid).expect("valid AID"),
            runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("runtime"),
        };
        let stale = session(REVOKED_AID, "rt-stale");
        let rotated = session(REVOKED_AID, "rt-rotated");
        let unknown = session(REVOKED_AID, "rt-unknown");
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        for (caller, sequence, revision) in [
            (&stale, 0, 1),
            (&rotated, 0, 1),
            (&rotated, 1, 5),
            (&session(SIBLING_AID, "rt-sibling"), 0, 0),
        ] {
            window
                .reserve_at_revision(caller, sequence, rev(revision))
                .expect("admitted");
        }
        // A late eviction below the rotated revision, and one at exactly that revision.
        for floor in [2, 5] {
            assert_eq!(
                window
                    .runtimes_of(&stale.principal, rev(floor))
                    .collect::<Vec<_>>(),
                [&stale.runtime],
                "floor {floor}"
            );
        }
        assert_eq!(window.runtimes_of(&stale.principal, rev(6)).count(), 2);
        assert_eq!(window.runtimes_of(&stale.principal, rev(1)).count(), 0);
        assert_eq!(
            [&stale, &rotated, &unknown].map(|caller| window.has_reached(caller, rev(5))),
            [false, true, false]
        );
        assert!(!window.has_reached(&rotated, rev(6)));
    }

    #[test]
    fn replay_window_reports_a_runtime_that_another_principal_claims() {
        let principal = |aid: &str| PrincipalAid::try_from(aid).expect("valid AID");
        let runtime =
            |name: &str| RuntimeSessionId::try_from(Box::<str>::from(name)).expect("runtime");
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        for (aid, name) in [
            (REVOKED_AID, "rt-shared"),
            (SIBLING_AID, "rt-shared"),
            (REVOKED_AID, "rt-own"),
        ] {
            let session = CallerSession {
                principal: principal(aid),
                runtime: runtime(name),
            };
            window.reserve(&session, 0).expect("admitted");
        }
        for (name, aid, claimed) in [
            ("rt-shared", REVOKED_AID, true),
            ("rt-own", REVOKED_AID, false),
            ("rt-own", SIBLING_AID, true),
            ("rt-unknown", REVOKED_AID, false),
        ] {
            assert_eq!(
                window.is_runtime_claimed_by_other(&runtime(name), &principal(aid)),
                claimed,
                "{name} {aid}"
            );
        }
    }

    #[test]
    fn replay_window_evict_principal_ignores_zero_floor() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");

        assert!(!window.is_principal_evicted(&first));
        assert_eq!(
            window.evict_principal(&first, AuthorityRevision::new(0)),
            eviction(0, 0)
        );
        assert!(
            !window.is_principal_evicted(&first),
            "zero floor must never record an active revocation floor"
        );
        assert_eq!(
            window.evict_principal(&first, AuthorityRevision::new(1)),
            eviction(0, 1)
        );
        assert!(window.is_principal_evicted(&first));
    }

    #[test]
    fn replay_window_evict_principal_maintains_bounded_lru_floors() {
        let rev = AuthorityRevision::new;
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");
        let second = PrincipalAid::try_from(SIBLING_AID).expect("valid AID 2");
        let third = PrincipalAid::try_from(THIRD_AID).expect("valid AID 3");
        let unrevoked = PrincipalAid::try_from(UNREVOKED_AID).expect("valid AID 4");

        let _recorded = window.evict_principal(&first, rev(1));
        let _recorded = window.evict_principal(&second, rev(3));
        for (principal, evicted) in [(&first, true), (&second, true), (&unrevoked, false)] {
            assert_eq!(window.is_principal_evicted(principal), evicted);
        }
        assert_eq!(
            window.revocation_floors().state(),
            RevocationFloorState::Exact
        );

        // Refresh `first` to floor 5 so `second` holds the oldest floor, then displace it.
        let _recorded = window.evict_principal(&first, rev(5));
        let _recorded = window.evict_principal(&third, rev(1));
        assert_eq!(
            window.revocation_floors().state(),
            RevocationFloorState::Saturated {
                overflow_floor: rev(3)
            }
        );

        // The displaced `second` stays fenced at exactly its recorded floor. `first` keeps
        // its own higher floor. The overflow floor now also covers `third`, and fails
        // closed on a principal that was never revoked.
        for (principal, floor) in [(&second, 3), (&first, 5), (&third, 3), (&unrevoked, 3)] {
            assert!(window.is_principal_evicted(principal));
            assert_eq!(
                window.check_authority_revision(principal, rev(floor - 1)),
                Err(AuthorizationRefusal::Stale)
            );
            assert_eq!(
                window.check_authority_revision(principal, rev(floor)),
                Ok(())
            );
        }
    }

    #[test]
    fn an_eviction_below_the_overflow_floor_purges_up_to_that_floor() {
        let rev = AuthorityRevision::new;
        let principal = |aid: &str| PrincipalAid::try_from(aid).expect("valid AID");
        let revoked = principal(REVOKED_AID);
        let session = |runtime: &str| CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("runtime"),
        };
        for requested in [0, 1] {
            let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
            for (runtime, revision) in [("rt-below", 6), ("rt-at", 7)] {
                window
                    .reserve_at_revision(&session(runtime), 0, rev(revision))
                    .expect("admitted");
            }
            for (other, floor) in [(SIBLING_AID, 7), (THIRD_AID, 1), (UNREVOKED_AID, 1)] {
                let _recorded = window.evict_principal(&principal(other), rev(floor));
            }
            assert_eq!(
                window.revocation_floors().state(),
                RevocationFloorState::Saturated {
                    overflow_floor: rev(7)
                }
            );

            // The session at the floor survives; the one below it could never be used again.
            assert_eq!(
                window.evict_principal(&revoked, rev(requested)),
                eviction(1, 7)
            );
            assert_eq!(
                window.reserve_at_revision(&session("rt-at"), 0, rev(7)),
                Err(super::ReplayRefusal::Replayed)
            );
        }
    }

    #[test]
    fn displacing_a_lower_floor_never_lowers_the_overflow_floor() {
        let rev = AuthorityRevision::new;
        let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
        let _ = floors.raise("first", rev(5));
        let _ = floors.raise("second", rev(1));
        let _ = floors.raise("third", rev(9));
        assert_eq!(
            floors.state(),
            RevocationFloorState::Saturated {
                overflow_floor: rev(5)
            }
        );
    }
}
